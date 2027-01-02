# Exercise the packaged daemon under the same typed launcher
# boundary CriomOS uses. The fixture job may reach eval, but not build or SSH.
{
  pkgs,
  package,
  exchange,
  launch,
}:
let
  revision = "b432377d5ce462fca5c00cef390536ed9b4a84e8";
  fakeNix = pkgs.writeShellScriptBin "nix" ''
    printf '%s\n' "$*" >> /run/lojix-fixture-effects
    case "$1 $2" in
      'flake metadata') printf '%s\n' '{"locked":{"rev":"${revision}"}}' ;;
      'hash path') printf '%s\n' 'sha256-fixture=' ;;
      eval\ *) exit 41 ;;
      *) exit 99 ;;
    esac
  '';
  tools = "{ ${pkgs.systemd}/bin/systemd-run ${pkgs.bash}/bin/bash }";
  startupFile = "/run/lojix-startup.datom";
  launchPredecessor = pkgs.writeShellScript "launch-lojix-predecessor" ''
    exec ${launch} "$(${pkgs.coreutils}/bin/cat ${startupFile})"
  '';
  ownerAdmission = pkgs.writeText "check-lojix-owner-admission.py" ''
    import socket
    import sys

    with socket.socket(socket.AF_UNIX) as peer:
        peer.settimeout(30)
        peer.connect(sys.argv[1])
        assert peer.recv(1) == b"", "an unauthorized peer must be closed before greeting"
  '';
in
pkgs.testers.nixosTest {
  name = "lojix-startup-predecessor";
  nodes.machine = { ... }: {
    environment.systemPackages = [ package ];
    users.users.greeting-peer = {
      isNormalUser = true;
      extraGroups = [ "root" ];
    };
    systemd.services.lojix = {
      path = [ fakeNix ];
      serviceConfig = {
        Type = "notify";
        ExecStart = launchPredecessor;
        StateDirectory = "lojix";
      };
    };
  };
  testScript = ''
    start_all()
    state = "/var/lib/lojix/lojix.matrix"
    ordinary = "${exchange.assignment} LOJIX_ORDINARY_SOCKET=/fixture/ordinary-fixture.sock lojix"
    owner_socket = "/fixture/owner-fixture.sock"
    owner = "${exchange.assignment} LOJIX_OWNER_SOCKET=" + owner_socket + " lojix-meta"
    tools = "${tools}"
    startup_file = "${startupFile}"

    for archive, writer in [
        ("${../tests/fixtures/media-center/02620.matrix}", "Writer02620"),
        ("${../tests/fixtures/media-center/0283.matrix}", "Writer0283.NoRetainedJobs"),
        ("${../tests/fixtures/media-center/02623.matrix}", "Writer02623"),
        ("${../tests/fixtures/media-center/02912.matrix}", "Writer02912"),
        ("${../tests/fixtures/media-center/0301.matrix}", "Writer0301"),
    ]:
        machine.succeed(f"install -D -m 0600 {archive} {state}")
        machine.succeed(f"echo 'Some.{{ None {tools} }}' > {startup_file}")
        machine.fail("systemctl start lojix.service")
        machine.succeed("journalctl -u lojix.service -n 30 --no-pager | grep -F InterpretationRequired")
        machine.succeed("systemctl reset-failed lojix.service")
        machine.succeed(f"cmp {archive} {state}")
        machine.succeed("test ! -e /run/lojix-fixture-effects")

        cutover = f"Some.{{ Some.{writer} {tools} }}"
        machine.succeed(f"lojix-inspect-store 'TrialOpen.{{ {state} {cutover} }}' | grep -F TrialOpened")
        machine.succeed(f"cmp {archive} {state}")
        machine.succeed(f"echo '{cutover}' > {startup_file}")
        machine.succeed("systemctl start lojix.service || { journalctl -u lojix.service -n 50 --no-pager; exit 1; }")
        machine.succeed("systemctl is-active lojix.service")
        machine.succeed(f"chmod g+rw {owner_socket}")
        machine.succeed(f"${pkgs.util-linux}/bin/runuser -u greeting-peer -- ${pkgs.python3}/bin/python3 ${ownerAdmission} {owner_socket}")
        machine.succeed(f"chmod g-rw {owner_socket}")
        receipt = machine.succeed(f"{owner} ReadTargetTools").strip()
        assert receipt == "TargetToolsRead.{ Some.${pkgs.systemd}/bin/systemd-run Some.${pkgs.bash}/bin/bash None None None }", receipt
        machine.wait_until_succeeds(f"{ordinary} 'QueryGenerations.ByDeployment.{{ 1 }}' | grep -F 'Failed.{{ Eval'")
        commands = machine.succeed("cat /run/lojix-fixture-effects").splitlines()
        assert len(commands) == 6, commands
        assert commands[-1].startswith("eval "), commands

        machine.succeed("systemctl stop lojix.service")
        machine.succeed(f"lojix-inspect-store 'InspectHorizon.{{ {state} }}' | grep -x NoInterpretationRequired")
        machine.succeed(f"echo 'Some.{{ None {tools} }}' > {startup_file}")
        machine.succeed("systemctl start lojix.service || { journalctl -u lojix.service -n 50 --no-pager; exit 1; }")
        machine.succeed(f"{ordinary} 'QueryGenerations.ByDeployment.{{ 1 }}' | grep -F 'Failed.{{ Eval'")
        machine.succeed("test \"$(wc -l </run/lojix-fixture-effects)\" -eq 6")
        machine.succeed(f"systemctl stop lojix.service && rm {state} /run/lojix-fixture-effects")
  '';
}
