# Exercise the packaged, zero-argument daemon under the same typed launcher
# boundary CriomOS uses. The fixture job may reach eval, but not build or SSH.
{ pkgs, package }:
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
in
pkgs.testers.nixosTest {
  name = "lojix-startup-predecessor";
  nodes.machine = { ... }: {
    environment.systemPackages = [ package ];
    systemd.services.lojix = {
      path = [ fakeNix ];
      serviceConfig = {
        Type = "notify";
        ExecStart = "${package}/bin/lojix-nexus";
        StateDirectory = "lojix";
        EnvironmentFile = "/run/lojix-startup.env";
      };
    };
  };
  testScript = ''
    start_all()
    state = "/var/lib/lojix/lojix.matrix"
    ordinary = "LOJIX_ORDINARY_SOCKET=/fixture/ordinary-fixture.sock lojix"
    owner = "LOJIX_OWNER_SOCKET=/fixture/owner-fixture.sock lojix-meta"
    tools = "${tools}"

    for archive, writer in [
        ("${../tests/fixtures/media-center/02620.matrix}", "Writer02620"),
        ("${../tests/fixtures/media-center/0283.matrix}", "Writer0283.NoRetainedJobs"),
    ]:
        machine.succeed(f"install -D -m 0600 {archive} {state}")
        machine.succeed(f"echo 'LOJIX_STORE_STARTUP={{ None {tools} }}' > /run/lojix-startup.env")
        machine.fail("systemctl start lojix.service")
        machine.succeed("journalctl -u lojix.service -n 30 --no-pager | grep -F InterpretationRequired")
        machine.succeed("systemctl reset-failed lojix.service")
        machine.succeed(f"cmp {archive} {state}")
        machine.succeed("test ! -e /run/lojix-fixture-effects")

        machine.succeed(f"echo 'LOJIX_STORE_STARTUP={{ Some.{writer} {tools} }}' > /run/lojix-startup.env")
        machine.succeed("systemctl start lojix.service || { journalctl -u lojix.service -n 50 --no-pager; exit 1; }")
        machine.succeed("systemctl is-active lojix.service")
        receipt = machine.succeed(f"{owner} ReadTargetTools").strip()
        assert receipt == "TargetToolsRead.{ Some.${pkgs.systemd}/bin/systemd-run Some.${pkgs.bash}/bin/bash }", receipt
        machine.wait_until_succeeds(f"{ordinary} 'QueryGenerations.ByDeployment.{{ 1 }}' | grep -F 'Failed.{{ Eval'")
        commands = machine.succeed("cat /run/lojix-fixture-effects").splitlines()
        assert len(commands) == 6, commands
        assert commands[-1].startswith("eval "), commands

        machine.succeed("systemctl stop lojix.service")
        machine.succeed(f"lojix-inspect-store 'InspectHorizon.{{ {state} }}' | grep -x NoInterpretationRequired")
        machine.succeed(f"echo 'LOJIX_STORE_STARTUP={{ None {tools} }}' > /run/lojix-startup.env")
        machine.succeed("systemctl start lojix.service || { journalctl -u lojix.service -n 50 --no-pager; exit 1; }")
        machine.succeed(f"{ordinary} 'QueryGenerations.ByDeployment.{{ 1 }}' | grep -F 'Failed.{{ Eval'")
        machine.succeed("test \"$(wc -l </run/lojix-fixture-effects)\" -eq 6")
        machine.succeed(f"systemctl stop lojix.service && rm {state} /run/lojix-fixture-effects")
  '';
}
