{
  pkgs,
  package,
  horizonDefinition,
  exchange,
  completionTimeout ? 120,
}:
let
  candidate = pkgs.writeShellScriptBin "switch-to-configuration" ''
    printf '%s\n' entered > /run/activation-entered
    read -r outcome < /run/activation-release
    printf 'fixture activation exit=%s\n' "$outcome" >&2
    exit "$outcome"
  '';
  fakeNix = pkgs.writeShellScriptBin "nix" ''
    case "$1" in
      flake) printf '%s\n' '{"url":"github:fixture-owner/fixture-flake?ref=main","locked":{"rev":"0123456789abcdef0123456789abcdef01234567"}}' ;;
      eval) printf '%s\n' '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-activation-candidate.drv' ;;
      build) if [ -e /run/fixture-build-output ]; then cat /run/fixture-build-output; else printf '%s\n' '${candidate}'; fi ;;
      copy) exit 0 ;;
      *) exit 89 ;;
    esac
  '';
  # A login on the node has the system's tools first on its PATH, as the
  # target's own login shell does.
  fakeSsh = pkgs.writeShellScriptBin "ssh" ''
    for argument in "$@"; do command="$argument"; done
    PATH=/run/current-system/sw/bin:$PATH exec /bin/sh -c "$command"
  '';
  # qlo8: a candidate that, like a real switch, writes its boot entry and its
  # Home, then makes itself the running system, as activation does, and only
  # then fails late (exit 4 when released with 4), with units it could not
  # start. Its `sw` is the node's own, through a link the test makes, so the
  # node's tools stay on the path while it is the running system.
  lateHome = pkgs.writeText "fixture-home-manager-generation" "fixture Home";
  lateSwitch = pkgs.writeShellScript "fixture-late-switch" ''
    closure=$(dirname "$(dirname "$(readlink -f "$0")")")
    mkdir -p /run/fixture-boot/loader/entries /run/fixture-home
    printf 'default fixture-late.conf\n' > /run/fixture-boot/loader/loader.conf
    printf 'title fixture\noptions init=%s/init quiet\n' "$closure" > /run/fixture-boot/loader/entries/fixture-late.conf
    ln -sfn ${lateHome} /run/fixture-home/current-home
    ln -sfn "$closure" /run/current-system
    printf '%s\n' entered > /run/activation-entered
    read -r outcome < /run/activation-release
    printf 'fixture late activation exit=%s\n' "$outcome" >&2
    exit "$outcome"
  '';
  lateCandidate = pkgs.runCommand "fixture-late-candidate" { } ''
    mkdir -p $out/bin
    cp ${lateSwitch} $out/bin/switch-to-configuration
    ln -s /run/fixture-system-sw $out/sw
  '';
  # qlo8: a candidate whose `boot` ends at once, for a BootPending generation.
  bootCandidate = pkgs.writeShellScriptBin "switch-to-configuration" ''
    printf 'fixture boot candidate action=%s\n' "$1" >&2
  '';
  # Subscribe before checking the socket. A refused stale socket waits for its
  # replacement event; there is no clock-driven connection loop.
  socketReady = pkgs.writeText "activation-socket-ready.py" ''
    import ctypes, os, socket
    library = ctypes.CDLL(None, use_errno=True)
    descriptor = library.inotify_init1(os.O_CLOEXEC)
    assert descriptor >= 0
    assert library.inotify_add_watch(descriptor, b"/run/lojix", 0x100 | 0x200 | 0x80) >= 0
    while True:
        connection = socket.socket(socket.AF_UNIX)
        try:
            connection.connect("/run/lojix/ordinary.sock")
            connection.close()
            break
        except (FileNotFoundError, ConnectionRefusedError):
            connection.close()
            os.read(descriptor, 65536)
    os.close(descriptor)
  '';
  # Returns once the daemon's journal says its observer for deployment $1 is
  # attached. The journal is followed, so the line is an event waited for; the
  # follower is stopped once it has been read, and a journal that ends without
  # the line fails.
  observerAttached = pkgs.writeShellScript "observer-attached" ''
    ${pkgs.systemd}/bin/journalctl -u lojix.service -f -n all -o cat | {
      while read -r line; do
        case "$line" in
          *"observer attached deployment=$1 "*)
            ${pkgs.procps}/bin/pkill -x journalctl
            exit 0
            ;;
        esac
      done
      exit 1
    }
  '';
  # The real ordinary client supplies both the subscription-ready event and
  # the terminal event. FIFOs make each test boundary an announced event.
  watchDeployment = pkgs.writeText "activation-watch.py" ''
    import os, re, subprocess, sys
    identifier = sys.argv[1]
    client = "${package}/bin/lojix"
    process = subprocess.Popen([client, "WatchDeployments.{ None Some.fixture-cluster Some.atlas }"],
                               stdout=subprocess.PIPE, text=True, bufsize=1)
    opening = process.stdout.readline()
    match = re.search(r"DeploymentsWatched\.\{\s*(\d+)", opening)
    assert match, opening
    with open("/run/activation-watch-ready", "w") as ready:
        ready.write(opening)
    terminal_event = None
    try:
        for event in process.stdout:
            if re.search(r"DeploymentPhaseObserved\.\{\s*" + identifier + r"\s", event) and (
                "Some.Succeeded" in event or "Some.Failed." in event):
                terminal_event = event
                break
        else:
            raise AssertionError("watch ended before the terminal event")
    finally:
        subprocess.run([client, "Unwatch.{ " + match.group(1) + " }"], check=True)
        process.wait()
    with open("/run/activation-terminal", "w") as terminal:
        terminal.write(terminal_event)
  '';
in
pkgs.testers.nixosTest {
  name = "lojix-same-host-activation-recovery";
  nodes.machine = {
    environment.systemPackages = [
      package
      fakeNix
      fakeSsh
      candidate
      pkgs.python3
    ];
    # Each candidate names the same program, so only one can be on the system
    # path; the others are kept valid in the node's store as dependencies.
    system.extraDependencies = [
      lateCandidate
      bootCandidate
    ];
    systemd.services.lojix = {
      environment = exchange.environment;
      wantedBy = [ "multi-user.target" ];
      unitConfig.StartLimitIntervalSec = 0;
      serviceConfig = {
        ExecStart = "${package}/bin/lojix-nexus";
        Restart = "always";
        StateDirectory = "lojix";
        Environment = [
          "HOME=/root"
          "PATH=${
            pkgs.lib.makeBinPath [
              fakeNix
              fakeSsh
              pkgs.systemd
              pkgs.coreutils
              candidate
            ]
          }"
        ];
      };
      preStart = ''
        mkdir -p /run/lojix
        install -m 0644 ${horizonDefinition}/horizon-definition.datom /var/lib/lojix/horizon-definition.datom
      '';
    };
  };
  testScript = ''
    import json

    start_all()
    machine.wait_for_unit("lojix.service")

    def ready():
        machine.succeed("timeout ${toString completionTimeout} ${pkgs.python3}/bin/python ${socketReady}")

    def query(identifier):
        return machine.succeed("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'QueryGenerations.ByDeployment.{ " + str(identifier) + " }'")

    ready()
    machine.succeed("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'Configure.{ /run/lojix/ordinary.sock 432 /run/lojix/meta.sock 384 /var/lib/lojix atlas NoTestDefaults }' | grep -F Configured")
    machine.succeed("systemctl restart lojix.service")
    ready()
    # A new store has no target tool; the owner sets each to the path this
    # machine has and reads them back.
    for tool, name in [("SystemdRun", "systemd-run"), ("Bash", "bash")]:
        machine.succeed("${exchange.assignment} LOJIX_OWNER_SOCKET=/run/lojix/meta.sock ${package}/bin/lojix-meta 'SetTargetTool." + tool + "./run/current-system/sw/bin/" + name + "' | grep -F TargetToolSet.")
    tools = machine.succeed("${exchange.assignment} LOJIX_OWNER_SOCKET=/run/lojix/meta.sock ${package}/bin/lojix-meta ReadTargetTools").strip()
    assert tools == "TargetToolsRead.{ Some./run/current-system/sw/bin/systemd-run Some./run/current-system/sw/bin/bash }", tools
    # Each request reaches a held candidate only after the real profile write.
    # Killing the admitting daemon must neither kill that unit nor turn the
    # profile match into a public Succeeded.
    for identifier, candidate_exit in [(1, 0), (2, 37), (3, 0)]:
        if identifier == 3:
            machine.succeed("mount -t tmpfs tmpfs /sys/firmware; mkdir -p /sys/firmware/efi/efivars")
            machine.succeed("printf loader >/sys/firmware/efi/efivars/LoaderInfo-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f; printf variable >/sys/firmware/efi/efivars/LoaderEntryDefault-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f; mount -o remount,ro /sys/firmware")
        machine.succeed("mkfifo /run/activation-entered /run/activation-release /run/activation-watch-ready /run/activation-terminal")
        request = "Deploy.{ fixture-cluster atlas BaseHost /var/lib/lojix/horizon-definition.datom NoSecrets github:fixture-owner/fixture-flake?ref=main { ssh-ng://fixture-copy.invalid root@fixture-activate.invalid } Direct { checks.fixture-a } ActivateNow ResolveAndRecord None [] }"
        admission = machine.succeed("${exchange.assignment} LOJIX_OWNER_SOCKET=/run/lojix/meta.sock ${package}/bin/lojix-meta " + json.dumps(request))
        assert "DeployAccepted.{ " + str(identifier) + " " in admission, admission
        try:
            machine.succeed("timeout ${toString completionTimeout} cat /run/activation-entered")
        except Exception:
            machine.log(query(identifier))
            machine.log(machine.succeed("journalctl -u lojix.service -u lojix-self-switch-deploy-" + str(identifier) + ".service --no-pager -o cat"))
            raise
        assert machine.succeed("readlink -f /nix/var/nix/profiles/system").strip() == "${candidate}"
        before = query(identifier)
        assert "Succeeded" not in before and "Failed" not in before, before
        old_pid = machine.succeed("systemctl show lojix.service -p MainPID --value").strip()
        machine.succeed("systemctl kill --kill-whom=all --signal=KILL lojix.service; systemctl start lojix.service")
        ready()
        assert machine.succeed("systemctl show lojix.service -p MainPID --value").strip() != old_pid
        held = query(identifier)
        assert "Succeeded" not in held and "Failed" not in held, held
        machine.succeed("systemctl show lojix-self-switch-deploy-" + str(identifier) + ".service -p ActiveState --value | grep -Fx activating")
        machine.succeed("systemd-run --unit=fixture-watch-" + str(identifier) + " --setenv=${exchange.assignment} --setenv=LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${pkgs.python3}/bin/python ${watchDeployment} " + str(identifier))
        machine.succeed("timeout ${toString completionTimeout} cat /run/activation-watch-ready")
        machine.succeed("printf '%s\n' " + str(candidate_exit) + " >/run/activation-release")
        event = machine.succeed("timeout ${toString completionTimeout} cat /run/activation-terminal")
        terminal = query(identifier)
        journal = machine.succeed("journalctl -u lojix-self-switch-deploy-" + str(identifier) + ".service --no-pager -o cat")
        if identifier == 1:
            assert "Some.Succeeded" in event and "Some.Succeeded" in terminal, terminal
            assert "not-applicable" in journal and "LoaderInfo-absent" in journal, journal
            generation = machine.succeed("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'QueryGenerations.ByGeneration.{ 1 }'")
            assert "BaseHost" in generation and "Current" in generation, generation
        else:
            assert "Some.Failed." in event and "Some.Failed." in terminal, terminal
            assert "Succeeded" not in terminal, terminal
            assert "activation step failed command=" in journal, journal
            if identifier == 2:
                assert "exit=37" in journal and "switch-to-configuration switch" in journal, journal
            else:
                assert "bootctl set-default" in journal and "Read-only file system" in journal, journal
        # A second successor must preserve the already acknowledged outcome.
        machine.succeed("systemctl restart lojix.service")
        ready()
        preserved = query(identifier)
        assert ("Some.Succeeded" if identifier == 1 else "Some.Failed.") in preserved, preserved
        machine.succeed("rm /run/activation-entered /run/activation-release /run/activation-watch-ready /run/activation-terminal")

    # k5jm: with no restart, the daemon that dispatched the activation follows
    # it to its end through PID 1 reloads, as a real switch makes; each reload
    # announces every unit anew, far more than one stream queues.
    machine.succeed("umount /sys/firmware")
    machine.succeed("mkfifo /run/activation-entered /run/activation-release /run/activation-watch-ready /run/activation-terminal")
    request = "Deploy.{ fixture-cluster atlas BaseHost /var/lib/lojix/horizon-definition.datom NoSecrets github:fixture-owner/fixture-flake?ref=main { ssh-ng://fixture-copy.invalid root@fixture-activate.invalid } Direct { checks.fixture-a } ActivateNow ResolveAndRecord None [] }"
    admission = machine.succeed("${exchange.assignment} LOJIX_OWNER_SOCKET=/run/lojix/meta.sock ${package}/bin/lojix-meta " + json.dumps(request))
    assert "DeployAccepted.{ 4 " in admission, admission
    machine.succeed("timeout ${toString completionTimeout} cat /run/activation-entered")
    dispatching_pid = machine.succeed("systemctl show lojix.service -p MainPID --value").strip()
    # The observer is attached before PID 1 reloads, so the reloads are the
    # ones it must survive.
    machine.succeed("timeout ${toString completionTimeout} ${observerAttached} 4")
    machine.succeed("systemctl daemon-reload")
    machine.succeed("systemctl daemon-reload")
    machine.succeed("systemd-run --unit=fixture-watch-4 --setenv=${exchange.assignment} --setenv=LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${pkgs.python3}/bin/python ${watchDeployment} 4")
    machine.succeed("timeout ${toString completionTimeout} cat /run/activation-watch-ready")
    machine.succeed("printf '%s\n' 0 >/run/activation-release")
    try:
        event = machine.succeed("timeout ${toString completionTimeout} cat /run/activation-terminal")
    except Exception:
        machine.log(query(4))
        machine.log(machine.succeed("journalctl -u lojix.service --no-pager -o cat"))
        raise
    terminal = query(4)
    assert "Some.Succeeded" in event and "Some.Succeeded" in terminal, terminal
    # The deployment's generation is the node's Current, not an older one.
    assert "Current" in terminal, terminal
    assert machine.succeed("systemctl show lojix.service -p MainPID --value").strip() == dispatching_pid
    machine.succeed("journalctl -u lojix.service --no-pager -o cat | grep -F 'observer completion deployment=4 '")

    # qlo8: a detached self-switch that fails late, after the profile, the boot
    # entry, the Home and the running system changed, with the daemon cycled
    # while it ran. Its failed receipt stays; the firmware overrides are still
    # cleared; the owner's Reconcile takes the closure only as Lojix's own
    # receipt names it, records the generation the node runs, reading each
    # place on its own, ends the generation staged before it, and leaves the
    # receipt untouched.
    def meta(request):
        return machine.succeed("${exchange.assignment} LOJIX_OWNER_SOCKET=/run/lojix/meta.sock ${package}/bin/lojix-meta " + json.dumps(request))

    def flat(text):
        return " ".join(text.split())

    def deployment_records(listing):
        # The second vector of a Queried listing, the deployment records,
        # without the database marker after it, which every commit moves.
        text = flat(listing)
        start = text.index("[")
        depth = 0
        for position in range(start, len(text)):
            depth += {"[": 1, "]": -1}.get(text[position], 0)
            if depth == 0:
                break
        return text[text.index("[", position + 1):].rsplit(" {", 1)[0]

    host = "Deploy.{ fixture-cluster atlas BaseHost /var/lib/lojix/horizon-definition.datom NoSecrets github:fixture-owner/fixture-flake?ref=main { ssh-ng://fixture-copy.invalid root@fixture-activate.invalid } Direct { checks.fixture-a } "
    # A staged generation, BootPending, before the late switch.
    machine.succeed("printf '%s\n' ${bootCandidate} >/run/fixture-build-output")
    assert "DeployAccepted.{ 5 " in flat(meta(host + "SetBootProfile ResolveAndRecord None [] }"))
    machine.wait_until_succeeds("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'QueryGenerations.ByDeployment.{ 5 }' | grep -F Some.Succeeded", timeout=${toString completionTimeout})
    assert "BootPending" in flat(machine.succeed("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'QueryGenerations.ByGeneration.{ 5 }'"))

    system = machine.succeed("readlink -f /run/current-system").strip()
    machine.succeed("ln -sfn " + system + "/sw /run/fixture-system-sw")
    machine.succeed("mount -t tmpfs tmpfs /sys/firmware; mkdir -p /sys/firmware/efi/efivars")
    machine.succeed("printf loader >/sys/firmware/efi/efivars/LoaderInfo-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f")
    # Stale overrides that name an entry that exists, so that, left in place,
    # they would select it over the new default.
    machine.succeed("mkdir -p /run/fixture-boot/loader/entries; printf 'title stale\\noptions init=%s/init\\n' ${candidate} >/run/fixture-boot/loader/entries/fixture-stale.conf")
    for variable in ["LoaderEntryDefault", "LoaderEntryOneShot"]:
        machine.succeed("${pkgs.python3}/bin/python -c \"open('/sys/firmware/efi/efivars/" + variable + "-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f', 'wb').write(b'\\x07\\x00\\x00\\x00' + 'fixture-stale.conf'.encode('utf-16-le') + b'\\x00\\x00')\"")
    machine.succeed("printf '%s\n' ${lateCandidate} >/run/fixture-build-output")
    machine.succeed("rm -f /run/activation-entered /run/activation-release /run/activation-watch-ready /run/activation-terminal")
    machine.succeed("mkfifo /run/activation-entered /run/activation-release /run/activation-watch-ready /run/activation-terminal")
    assert "DeployAccepted.{ 6 " in flat(meta(host + "ActivateNow ResolveAndRecord None [] }"))
    machine.succeed("timeout ${toString completionTimeout} cat /run/activation-entered")
    assert machine.succeed("readlink -f /nix/var/nix/profiles/system").strip() == "${lateCandidate}"
    assert machine.succeed("readlink -f /run/current-system").strip() == "${lateCandidate}"
    predecessor_pid = machine.succeed("systemctl show lojix.service -p MainPID --value").strip()
    machine.succeed("systemctl kill --kill-whom=all --signal=KILL lojix.service; systemctl start lojix.service")
    ready()
    assert machine.succeed("systemctl show lojix.service -p MainPID --value").strip() != predecessor_pid
    machine.succeed("systemd-run --unit=fixture-watch-6 --setenv=${exchange.assignment} --setenv=LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${pkgs.python3}/bin/python ${watchDeployment} 6")
    machine.succeed("timeout ${toString completionTimeout} cat /run/activation-watch-ready")
    machine.succeed("printf '%s\n' 4 >/run/activation-release")
    event = machine.succeed("timeout ${toString completionTimeout} cat /run/activation-terminal")
    assert "Some.Failed." in event, event
    failed = query(6)
    assert "Some.Failed.{ Activate ActivationFailed" in flat(failed) and "Some.4" in flat(failed), failed
    journal = machine.succeed("journalctl -u lojix-self-switch-deploy-6.service --no-pager -o cat")
    assert "switch-to-configuration switch exit=4" in journal, journal
    assert journal.index("switch-to-configuration switch exit=4") < journal.index("activation step completed command=bootctl set-oneshot"), journal
    assert "activation step completed command=bootctl set-default" in journal, journal
    machine.fail("ls /sys/firmware/efi/efivars/LoaderEntryOneShot-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f")
    machine.fail("ls /sys/firmware/efi/efivars/LoaderEntryDefault-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f")
    # Lojix still records the earlier Current and the staged BootPending.
    assert "Current" in flat(machine.succeed("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'QueryGenerations.ByGeneration.{ 4 }'"))
    assert "BootPending" in flat(machine.succeed("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'QueryGenerations.ByGeneration.{ 5 }'"))
    receipt = deployment_records(failed)

    places = "{ /run/current-system /nix/var/nix/profiles/system /run/fixture-boot/loader /sys/firmware/efi/efivars [ { root /run/fixture-home/current-home } ] }"
    route = "{ ssh-ng://fixture-copy.invalid root@fixture-activate.invalid }"
    def reconcile(identifier, closure):
        return flat(meta("Reconcile.{ fixture-cluster atlas " + str(identifier) + " " + closure + " " + route + " " + places + " }"))

    assert "ReconcileRejected.Marked.{ NotLiveActivation None" in reconcile(5, "${lateCandidate}")
    # Lojix binds a closure to a deployment only by its own records of it.
    assert "ReconcileRejected.Marked.{ ClosureUnbound None" in reconcile(4, "${lateCandidate}")
    assert "ReconcileRejected.Marked.{ ClosureUnbound None" in reconcile(6, "${candidate}")
    assert "ReconcileRejected.Marked.{ DeploymentSuperseded None" in reconcile(4, "${candidate}")
    # The running system is read on its own: the profile alone is not enough.
    machine.succeed("ln -sfn " + system + " /run/current-system")
    stopped = reconcile(6, "${lateCandidate}")
    assert "ReconcileRejected.Marked.{ ClosureNotLive Some.{ { Other." + system + " } { Closure } " in stopped, stopped
    machine.succeed("ln -sfn ${lateCandidate} /run/current-system")
    reconciled = reconcile(6, "${lateCandidate}")
    assert reconciled.startswith("Reconciled.{"), reconciled
    assert "{ 6 6 fixture-cluster atlas BaseHost LiveActivation Current Some.${lateCandidate} " in reconciled, reconciled
    assert "{ { Closure } { Closure } { Some.fixture-late.conf None None { Closure } } [ { root Embedded.${lateHome} } ] }" in reconciled, reconciled
    assert "[ 4 5 ]" in reconciled, reconciled
    # Asked again, the generation is the Current of the closure already, and
    # nothing is left to end.
    again = reconcile(6, "${lateCandidate}")
    assert again.startswith("Reconciled.{") and "Embedded.${lateHome} } ] } [] " in again, again
    machine.succeed("ln -sfn " + system + " /run/current-system")

    # The receipt is unchanged, markers included, and survives a successor.
    for restart in [False, True]:
        if restart:
            machine.succeed("systemctl restart lojix.service")
            ready()
        after = query(6)
        assert deployment_records(after) == receipt, (receipt, after)
        assert "Current" in flat(after), after
        for identifier in [4, 5]:
            demoted = flat(machine.succeed("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'QueryGenerations.ByGeneration.{ " + str(identifier) + " }'"))
            assert "Recent" in demoted and "Current" not in demoted and "BootPending" not in demoted, demoted
    machine.succeed("umount /sys/firmware; rm /run/fixture-build-output /run/fixture-system-sw /run/activation-entered /run/activation-release /run/activation-watch-ready /run/activation-terminal")
  '';
}
