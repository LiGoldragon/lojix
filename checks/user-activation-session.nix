# The real daemon activates a Home through a real user manager. Each account
# runs its activation as itself, on its own logind session and user bus, never
# on the daemon's environment: alpha by its own login, beta through root, and
# an account with no lingering session fails at activation and keeps no
# profile. Before the owner sets bash, a Home activation fails naming it and
# activates nothing. Nix and SSH are the only fake effect boundaries.
{
  pkgs,
  package,
  horizonDefinition,
  completionTimeout ? 120,
}:
let
  candidate = pkgs.runCommand "lojix-session-candidate" { } ''
    mkdir -p "$out"
    cat > "$out/activate" <<'SCRIPT'
    #!${pkgs.runtimeShell}
    set -eu
    test "$1" = --driver-version
    test "$2" = 1
    test "$TMPDIR" = /tmp
    test "$XDG_RUNTIME_DIR" = "/run/user/$(id -u)"
    test "$DBUS_SESSION_BUS_ADDRESS" = "unix:path=$XDG_RUNTIME_DIR/bus"
    systemctl --user show-environment >/dev/null
    printf '%s\n' "$(id -u)" > "$HOME/activation-uid"
    SCRIPT
    chmod +x "$out/activate"
  '';
  fake-nix = pkgs.writeShellScriptBin "nix" ''
    case "$1" in
      flake) printf '%s\n' '{"url":"github:fixture-owner/fixture-flake?ref=main","locked":{"rev":"0123456789abcdef0123456789abcdef01234567"}}' ;;
      eval) printf '%s\n' '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-session.drv' ;;
      build) printf '%s\n' '${candidate}' ;;
      copy) exit 0 ;;
      *) exit 89 ;;
    esac
  '';
  # The login's own environment carries no session: the binding must find it.
  fake-ssh = pkgs.writeShellScriptBin "ssh" ''
    for argument in "$@"; do
      case "$argument" in
        *@fixture.invalid) login="''${argument%@fixture.invalid}" ;;
      esac
      command="$argument"
    done
    if [ "$login" = root ]; then
      exec /bin/sh -c "$command"
    fi
    exec runuser -u "$login" -- env -u XDG_RUNTIME_DIR -u DBUS_SESSION_BUS_ADDRESS /bin/sh -c "$command"
  '';
  # Both sockets answer before a request is sent. A missing or refused socket
  # waits for the next change in /run/lojix; there is no clock-driven loop.
  socketsReady = pkgs.writeText "session-sockets-ready.py" ''
    import ctypes, os, socket
    library = ctypes.CDLL(None, use_errno=True)
    descriptor = library.inotify_init1(os.O_CLOEXEC)
    assert descriptor >= 0
    assert library.inotify_add_watch(descriptor, b"/run/lojix", 0x100 | 0x200 | 0x80) >= 0
    for path in ["/run/lojix/ordinary.sock", "/run/lojix/meta.sock"]:
        while True:
            connection = socket.socket(socket.AF_UNIX)
            try:
                connection.connect(path)
                connection.close()
                break
            except (FileNotFoundError, ConnectionRefusedError):
                connection.close()
                os.read(descriptor, 65536)
    os.close(descriptor)
  '';
  sessionDriver = pkgs.writeScriptBin "lojix-session-driver" ''
    #!${pkgs.python3}/bin/python3
    import os, signal, subprocess, sys
    def expired(*_):
        raise TimeoutError("deployment watch did not reach a terminal")
    signal.signal(signal.SIGALRM, expired)
    signal.alarm(${toString completionTimeout})
    user, login, expected = sys.argv[1:]
    env = dict(os.environ, LOJIX_ORDINARY_SOCKET="/run/lojix/ordinary.sock", LOJIX_OWNER_SOCKET="/run/lojix/meta.sock")
    watch = subprocess.Popen(["${package}/bin/lojix", "WatchDeployments.{ None Some.fixture-cluster Some.atlas }"], env=env, stdout=subprocess.PIPE, text=True)
    try:
        opened = watch.stdout.readline()
        print(opened, end="", flush=True)
        assert opened.startswith("DeploymentsWatched."), opened
        request = "Deploy.UserEnvironment.{ fixture-cluster atlas " + user + " /var/lib/lojix/horizon-definition.datom NoSecrets github:fixture-owner/fixture-flake?ref=main { ssh-ng://fixture.invalid " + login + "@fixture.invalid } Direct { checks.fixture-a } HomeManagerNixProfileV1 ActivateNow ResolveAndRecord None [] }"
        admitted = subprocess.run(["${package}/bin/lojix-meta", request], env=env, capture_output=True, text=True, check=True)
        print(admitted.stdout, end="", flush=True)
        assert admitted.stdout.startswith("DeployAccepted."), admitted.stdout
        for event in watch.stdout:
            print(event, end="", flush=True)
            if any(marker in event for marker in ["Some.Succeeded", "Some.Failed.", "Some.Rejected."]):
                assert expected in event, event
                break
        else:
            raise AssertionError("watch ended before deployment terminal")
    finally:
        watch.terminate()
        watch.wait(timeout=10)
  '';
in
pkgs.testers.nixosTest {
  name = "lojix-user-activation-session";
  nodes.machine =
    { ... }:
    {
      users.users.alpha = {
        isNormalUser = true;
        uid = 1201;
        linger = true;
      };
      users.users.beta = {
        isNormalUser = true;
        uid = 1407;
        linger = true;
      };
      users.users.absent = {
        isNormalUser = true;
        uid = 1609;
      };
      environment.systemPackages = [
        package
        fake-nix
        fake-ssh
        pkgs.nix
        sessionDriver
      ];
      systemd.services.lojix = {
        wantedBy = [ "multi-user.target" ];
        # The remote command runs under flock and bash, as on a real host.
        path = [
          fake-nix
          fake-ssh
          pkgs.bash
          pkgs.systemd
          pkgs.coreutils
          pkgs.util-linux
          pkgs.nix
        ];
        environment.XDG_STATE_HOME = "/var/lib/lojix";
        # A wrong bus in the daemon's own environment must not reach activation.
        environment.DBUS_SESSION_BUS_ADDRESS = "unix:path=/wrong/bus";
        serviceConfig.ExecStart = "${package}/bin/lojix-nexus";
        preStart = ''
          mkdir -p /var/lib/lojix /run/lojix
          install -m 0644 ${horizonDefinition}/horizon-definition.datom /var/lib/lojix/horizon-definition.datom
        '';
      };
    };
  testScript = ''
    start_all()
    machine.wait_for_unit("lojix.service")

    def ready():
        machine.succeed("timeout ${toString completionTimeout} ${pkgs.python3}/bin/python ${socketsReady}")
    machine.wait_for_unit("user@1201.service")
    machine.wait_for_unit("user@1407.service")
    for user in ["alpha", "beta", "absent"]:
        machine.succeed("install -d -o " + user + " -g users " + " ".join("/home/" + user + suffix for suffix in ["/.local", "/.local/state", "/.local/state/nix", "/.local/state/nix/profiles"]))

    cli = "LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix "
    ready()
    machine.succeed(cli + "'Configure.{ /run/lojix/ordinary.sock 432 /run/lojix/meta.sock 384 /var/lib/lojix atlas NoTestDefaults }'")
    machine.succeed("systemctl restart lojix.service")
    machine.wait_for_unit("lojix.service")
    ready()
    # A new store has no target tool; the owner sets each to the path this
    # machine has. With bash alone unset a Home activation fails naming it
    # and activates nothing.
    meta = "LOJIX_OWNER_SOCKET=/run/lojix/meta.sock ${package}/bin/lojix-meta "
    for tool, name in [("Loginctl", "loginctl"), ("SystemdRun", "systemd-run"), ("Systemctl", "systemctl"), ("Runuser", "runuser"), ("NixEnv", "nix-env")]:
        machine.succeed(meta + "'SetTargetTool." + tool + "./run/current-system/sw/bin/" + name + "' | grep -F TargetToolSet.")
    machine.succeed("${sessionDriver}/bin/lojix-session-driver alpha alpha BashUnset")
    machine.fail("test -e /home/alpha/activation-uid")
    machine.fail("test -e /home/alpha/.local/state/nix/profiles/home-manager")
    machine.succeed(meta + "'SetTargetTool.Bash./run/current-system/sw/bin/bash' | grep -F TargetToolSet.")
    tools = machine.succeed(meta + "ReadTargetTools").strip()
    assert tools == "TargetToolsRead.{ Some./run/current-system/sw/bin/loginctl Some./run/current-system/sw/bin/systemd-run Some./run/current-system/sw/bin/bash Some./run/current-system/sw/bin/systemctl Some./run/current-system/sw/bin/runuser Some./run/current-system/sw/bin/nix-env }", tools
    for user, login in [("alpha", "alpha"), ("beta", "root"), ("absent", "root")]:
        terminal = "Some.Succeeded" if user != "absent" else "ActivationFailed"
        machine.succeed("${sessionDriver}/bin/lojix-session-driver " + user + " " + login + " " + terminal)
        if user != "absent":
            uid = "1201" if user == "alpha" else "1407"
            assert machine.succeed("cat /home/" + user + "/activation-uid").strip() == uid
            assert machine.succeed("readlink -f /home/" + user + "/.local/state/nix/profiles/home-manager").strip() == "${candidate}"
        else:
            machine.fail("test -e /home/absent/activation-uid")
            machine.fail("test -e /home/absent/.local/state/nix/profiles/home-manager")
  '';
}
