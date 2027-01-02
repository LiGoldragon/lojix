{
  description = "lojix — daemon-based deploy orchestrator";

  inputs = {
    base.url = "github:LiGoldragon/build-base";
    # The Horizon revision used by the deployed proposal producer pair. The VM
    # fixture below is composed by this revision's own `horizon-compose`, so a
    # fixture that has gone stale against the pinned schema fails the check at
    # build time instead of inside a booted guest.
    horizon = {
      url = "github:LiGoldragon/horizon-rs";
      inputs.base.follows = "base";
    };
  };

  # Every crate, third-party or member, is one buildRustCrate derivation.
  # Cargo.nix is generated from Cargo.lock by the build base's crate2nix and
  # committed, so evaluation imports no derivation. After editing a
  # Cargo.toml or Cargo.lock:
  #   nix run github:LiGoldragon/build-base#crate2nix -- generate
  outputs =
    {
      self,
      base,
      horizon,
    }:
    let
      lib = base.inputs.nixpkgs.lib;
      cargoNix = ./Cargo.nix;
      # Read rather than repeat: the joined package's name drifted to 1.0.1
      # while the workspace moved on without it.
      workspaceVersion = (builtins.fromTOML (builtins.readFile ./Cargo.toml)).package.version;

      # Local shells read links, loader entries, EFI and the unit's journal.
      # The package supplies the exact GNU utilities those readers use.
      localScriptPrograms = pkgs: [
        pkgs.bash
        pkgs.coreutils
        pkgs.findutils
        pkgs.gawk
        pkgs.gnugrep
        pkgs.gnused
        pkgs.systemd
        pkgs.util-linux
      ];
      daemonProgramPath =
        pkgs:
        lib.makeBinPath (
          localScriptPrograms pkgs
          ++ [
            pkgs.gitMinimal
            pkgs.hostname
            pkgs.nix
            pkgs.openssh
          ]
        );
      daemonLauncher =
        pkgs: binary: label: pathArguments:
        pkgs.runCommand label { nativeBuildInputs = [ pkgs.makeWrapper ]; } ''
          makeWrapper ${binary}/bin/lojix-nexus "$out/bin/lojix-nexus" ${lib.escapeShellArgs pathArguments}
        '';

      composed = lib.genAttrs base.lib.systems (
        system:
        let
          context = base.lib.contexts.${system};
          pkgs = context.pkgs;
          workspace = base.lib.workspace.${system} { inherit cargoNix; };
          members = workspace.packages;
          tools = members.lojix-offline-tools;
          # The offline tools but the bootstrap, which is wrapped below.
          offlineTools = pkgs.runCommand "lojix-offline-tools-${workspaceVersion}" { } ''
            mkdir -p "$out/bin"
            for executable in lojix-write-configuration lojix-inspect-store lojix-reset-store lojix-migrate-configuration; do
              cp ${tools}/bin/$executable "$out/bin/$executable"
            done
          '';
          # A maintained flake-owned bootstrap program. The wrapper keeps the
          # exact Nix/systemd executables in the app closure; it never depends
          # on an installed Lojix daemon, old socket, or ambient Lojix store.
          bootstrap = pkgs.runCommand "lojix-bootstrap" { nativeBuildInputs = [ pkgs.makeWrapper ]; } ''
            mkdir -p "$out/bin"
            cp ${tools}/bin/lojix-bootstrap "$out/bin/lojix-bootstrap"
            wrapProgram "$out/bin/lojix-bootstrap" \
              --set PATH ${daemonProgramPath pkgs} \
              --set LOJIX_BOOTSTRAP_OPENSSH ${pkgs.openssh}/bin/ssh
          '';
          # Some isolated checks substitute only Nix or SSH effects. They use
          # the same built daemon with a fixture launcher, never a production
          # environment switch that could replace its executables.
          fixtureDaemon = daemonLauncher pkgs members.lojix-nexus "lojix-nexus-effect-fixture" [
            "--prefix"
            "PATH"
            ":"
            (lib.makeBinPath (localScriptPrograms pkgs))
          ];
          nexus =
            (daemonLauncher pkgs members.lojix-nexus "lojix-nexus-${workspaceVersion}" [
              "--set"
              "PATH"
              (daemonProgramPath pkgs)
            ]).overrideAttrs
              (_: {
                passthru = { inherit fixtureDaemon; };
              });
        in
        {
          default = pkgs.symlinkJoin {
            name = "lojix-${workspaceVersion}";
            passthru.storeFileName = lib.removeSuffix "\n" (builtins.readFile ./data/store-file-name);
            paths = [
              nexus
              members.lojix-client
              members.meta-lojix-client
              offlineTools
              bootstrap
            ];
          };
          lojix-nexus = nexus;
          lojix = members.lojix-client;
          lojix-meta = members.meta-lojix-client;
          offline-tools = offlineTools;
          lojix-bootstrap = bootstrap;
        }
      );

      workspace = base.lib.workspaceOutputs {
        inherit cargoNix;
        memberChecks =
          { pkgs, check, ... }:
          {
            # The library's tests start `dbus-daemon`.
            lojix = environment pkgs "lojix" (check "lojix" [ "default" ]).tests [ "*" ] [ ] [ ];
            # The Nexus runs its deployment effects under `setsid`.
            lojix-nexus = environment pkgs "lojix-nexus" (check "lojix-nexus" [ "default" ]).tests [
              "*"
            ] [ ] [ ];
            # Inspect the actual lock handoff of the offline binaries, with no production test hook.
            lojix-offline-tools =
              environment pkgs "lojix-offline-tools" (check "lojix-offline-tools" [ "default" ]).tests [ "*" ]
                [ ]
                [ pkgs.strace ];
          };
        extraChecks =
          {
            pkgs,
            toolchain,
            check,
            ...
          }:
          let
            system = pkgs.stdenv.hostPlatform.system;
            package = self.packages.${system}.default;
            exchange =
              let
                name = lib.removeSuffix "\n" (builtins.readFile ./data/exchange-startup-environment);
                datum = lib.removeSuffix "\n" (builtins.readFile ./fixtures/data/exchange-startup.datom);
              in
              {
                inherit datum;
                assignment = "${name}=${lib.escapeShellArg datum}";
              };
            launchWithFixtureEffects = import ./checks/nexus-launcher.nix {
              inherit pkgs package exchange;
              nexusExecutable = "${self.packages.${system}.lojix-nexus.fixtureDaemon}/bin/lojix-nexus";
            };
            tests = member: (check member [ "default" ]).tests;
            # The named test binaries of a member's test build, run from its
            # source copy; nothing is compiled.
            named =
              member: names: flags:
              environment pkgs "${member}-${lib.concatStringsSep "-" names}" (tests member) names flags [ ];
            # The fixture Horizon definition is produced by the real
            # producer: the pinned horizon-rs `horizon-compose` reading the
            # authored HorizonConfiguration and ClusterDefinition beside this
            # flake. Nothing here restates the Horizon schema, so the fixture
            # cannot drift from the revision lojix pins.
            horizonDefinition =
              pkgs.runCommand "lojix-fixture-horizon-definition"
                {
                  nativeBuildInputs = [ horizon.packages.${system}.horizon-compose ];
                }
                ''
                  mkdir -p "$out"
                  horizon-compose "Compose.{ ${./checks/horizon/horizon-configuration.datom} ${./checks/horizon/cluster-definition.datom} }" \
                    > "$out/horizon-definition.datom"
                '';
            source =
              files:
              pkgs.lib.fileset.toSource {
                root = ./.;
                fileset = pkgs.lib.fileset.unions files;
              };
            # The two trait laws are read off the Rust text of the production
            # sources the shared preamble lists.
            lawSource = source [
              ./src
              ./nexus/src
              ./clients/ordinary/src
              ./clients/meta/src
              ./tools/src
              ./checks/production-rust.sh
              ./checks/no-free-functions.sh
              ./checks/no-inherent-methods.sh
            ];
            formatSource = source [
              ./src
              ./nexus
              ./clients
              ./tools
              ./fixtures
              ./tests
            ];
          in
          {
            build = package;

            nexus-binary = self.packages.${system}.lojix-nexus;

            nexus-packaged-programs =
              let
                launcher = "${self.packages.${system}.lojix-nexus}/bin/lojix-nexus";
                path = daemonProgramPath pkgs;
              in
              pkgs.runCommand "lojix-nexus-packaged-programs" { } ''
                # makeWrapper's --set writes the full path instead of
                # appending or trusting a service manager's environment.
                grep -Fx "export PATH='${path}'" ${launcher}
                ${pkgs.coreutils}/bin/env -i PATH=${path} ${pkgs.bash}/bin/bash -euc '
                  test "$(command -v awk)" = "${lib.getExe' pkgs.gawk "awk"}"
                  test "$(command -v sed)" = "${lib.getExe' pkgs.gnused "sed"}"
                  test "$(command -v readlink)" = "${lib.getExe' pkgs.coreutils "readlink"}"
                  test "$(command -v od)" = "${lib.getExe' pkgs.coreutils "od"}"
                  test "$(command -v sort)" = "${lib.getExe' pkgs.coreutils "sort"}"
                  test "$(command -v cut)" = "${lib.getExe' pkgs.coreutils "cut"}"
                  test "$(command -v tr)" = "${lib.getExe' pkgs.coreutils "tr"}"
                  test "$(command -v journalctl)" = "${lib.getExe' pkgs.systemd "journalctl"}"
                  test "$(command -v systemctl)" = "${lib.getExe' pkgs.systemd "systemctl"}"
                  test "$(command -v setsid)" = "${lib.getExe' pkgs.util-linux "setsid"}"
                  test "$(command -v nix)" = "${lib.getExe' pkgs.nix "nix"}"
                  test "$(command -v ssh)" = "${lib.getExe' pkgs.openssh "ssh"}"
                '
                touch "$out"
              '';

            # Every member's tests, as `cargo test --workspace` ran them.
            test = pkgs.linkFarm "lojix-test" {
              inherit (self.checks.${system})
                lojix
                lojix-nexus
                lojix-client
                meta-lojix-client
                lojix-offline-tools
                lojix-fixtures
                ;
            };

            # Process-level zero-argument startup witness with isolated XDG
            # roots, a fresh Memory, both authority tiers, and restart persistence.
            fresh-daemon-startup = named "lojix-nexus" [ "daemon_configuration" ] [ ];

            # The streaming deployment watch, process-level: a watch prints
            # DeploymentsWatched and then each phase event of a deploy through
            # its terminal; each ordinary listing and the cache-retention watch
            # print the one line that answers them and the Nexus closes; a
            # watcher whose peer closes is dropped. The watch test prints the
            # lines the client printed.
            deployment-watch = named "lojix-nexus" [ "deployment_watch" ] [ "--nocapture" ];

            # The `lojix` binary prints each reply as one line until the Nexus
            # closes, and exits 0.
            ordinary-client = self.checks.${system}.lojix-client;

            # What a failed deployment leaves behind: the command that failed,
            # how it ended, and the bounded redacted tail of stdout, stderr and,
            # for an activation run in its own unit, that unit's journal, in the
            # durable record and in the event log.
            failure-evidence = named "lojix" [ "failure_evidence" "failure_evidence_paths" ] [ ];

            # What the Nexus says when it cannot do what was asked: a copy
            # failure naming the copy stage, and a deploy refusal that names no
            # deployment instead of aborting the daemon.
            deploy-honesty = named "lojix" [ "deploy_honesty" ] [ ];

            nexus-startup-rejects-arguments = pkgs.runCommand "lojix-nexus-startup-rejects-arguments" { } ''
              set +e
              ${pkgs.coreutils}/bin/env -i PATH=/empty-fixture-path ${package}/bin/lojix-nexus unexpected >stdout 2>stderr
              status=$?
              set -e
              if [ "$status" -eq 0 ]; then
                echo 'lojix-nexus accepted a malformed startup datum' >&2
                exit 1
              fi
              if ! grep -q 'Datom request did not decode' stderr; then
                echo 'lojix-nexus rejection did not name the launch boundary' >&2
                cat stderr >&2
                exit 1
              fi
              printf 'lojix nexus rejects startup arguments\n' > "$out"
            '';

            bootstrap-rejects-flags =
              let
                bootstrap = self.packages.${system}.lojix-bootstrap;
              in
              pkgs.runCommand "lojix-bootstrap-rejects-flags" { } ''
                set +e
                ${bootstrap}/bin/lojix-bootstrap --help >stdout 2>stderr
                status=$?
                set -e
                if [ "$status" -eq 0 ]; then
                  echo 'lojix-bootstrap accepted a flag' >&2
                  exit 1
                fi
                if ! grep -q 'BootstrapRejected' stderr; then
                  echo 'lojix-bootstrap did not report its strict inline boundary' >&2
                  cat stderr >&2
                  exit 1
                fi
                printf 'lojix bootstrap rejects flags before effects\n' > "$out"
              '';

            fmt = pkgs.runCommand "lojix-fmt" { nativeBuildInputs = [ toolchain ]; } ''
              find ${formatSource} -name '*.rs' -type f -print0 \
                | xargs -0 rustfmt --check --edition 2024
              touch $out
            '';

            horizon-pin =
              let
                manifest = builtins.fromTOML (builtins.readFile ./Cargo.toml);
                locked = builtins.fromJSON (builtins.readFile ./flake.lock);
                horizonDependency = manifest.workspace.dependencies.horizon-lib;
                horizonInput = locked.nodes.${locked.nodes.${locked.root}.inputs.horizon};
              in
              assert lib.assertMsg (
                horizonDependency.rev == horizonInput.locked.rev
              ) "Cargo.toml horizon-lib and flake.lock horizon select different commits";
              pkgs.runCommand "lojix-horizon-pin" { } "touch $out";

            no-free-functions = pkgs.runCommand "lojix-no-free-functions" { src = lawSource; } (
              builtins.readFile ./checks/no-free-functions.sh
            );

            no-inherent-methods = pkgs.runCommand "lojix-no-inherent-methods" { src = lawSource; } (
              builtins.readFile ./checks/no-inherent-methods.sh
            );

            # A retained transient is the PID-1 handoff receipt available after
            # the initiating service cgroup dies. `--wait` intentionally remains
            # blocked while `RemainAfterExit=yes` retains that receipt; stopping
            # the unit is the event that releases the waiter.
            retained-transient-semantics = pkgs.testers.nixosTest {
              name = "lojix-retained-transient-semantics";
              nodes.machine = { ... }: { };
              testScript = ''
                start_all()
                machine.succeed(
                    "systemd-run --unit=lojix-retained-result --no-block --service-type=oneshot --remain-after-exit ${pkgs.coreutils}/bin/true"
                )
                machine.wait_for_unit("lojix-retained-result.service")
                machine.succeed(
                    "systemctl show lojix-retained-result.service --property=LoadState --property=ActiveState --property=Result | grep -Fx 'LoadState=loaded' && systemctl show lojix-retained-result.service --property=LoadState --property=ActiveState --property=Result | grep -Fx 'ActiveState=active' && systemctl show lojix-retained-result.service --property=LoadState --property=ActiveState --property=Result | grep -Fx 'Result=success'"
                )
                machine.succeed(
                    "systemd-run --unit=lojix-retained-waiter --wait --service-type=oneshot --remain-after-exit ${pkgs.coreutils}/bin/true >/run/lojix-retained-waiter.out 2>&1 & echo $! >/run/lojix-retained-waiter.pid"
                )
                machine.wait_for_unit("lojix-retained-waiter.service")
                machine.succeed("kill -0 $(cat /run/lojix-retained-waiter.pid)")
                machine.succeed("systemctl stop lojix-retained-waiter.service")
                machine.wait_until_succeeds("! kill -0 $(cat /run/lojix-retained-waiter.pid)")
              '';
            };

            # What an activation prints inside a `systemd-run --collect --wait`
            # unit goes to that unit's journal, not to the caller, and the
            # journal still holds it once the failed unit has been collected:
            # the read a failed self-switch or boot-once makes for its evidence.
            collected-transient-journal = pkgs.testers.nixosTest {
              name = "lojix-collected-transient-journal";
              nodes.machine = { ... }: { };
              testScript = ''
                start_all()
                machine.wait_for_unit("multi-user.target")
                status, output = machine.execute(
                    "systemd-run --unit=lojix-journal-witness --collect --wait --service-type=oneshot /bin/sh -c 'echo cause-on-stdout; echo cause-on-stderr >&2; exit 4' 2>&1"
                )
                assert status != 0, "the unit's failure reaches the caller"
                assert "cause-on-stdout" not in output, output
                machine.wait_until_succeeds(
                    "systemctl show lojix-journal-witness.service --property=LoadState | grep -Fx LoadState=not-found"
                )
                journal = machine.succeed(
                    "journalctl --unit=lojix-journal-witness.service --lines=200 --no-pager --output=cat"
                )
                assert "cause-on-stdout" in journal, journal
                assert "cause-on-stderr" in journal, journal
              '';
            };

            startup-predecessor = import ./checks/startup-predecessor.nix {
              inherit
                pkgs
                package
                exchange
                ;
              launch = launchWithFixtureEffects;
            };

            # A deployment of a node other than the daemon host realizes in the
            # target's own store: derivation copy, remote build, target GC root,
            # a presence-only copy stage, and an ignored builder. Real Nix and
            # SSH between two machines; see the file for the one fake boundary.
            target-store-realization = import ./checks/target-store-realization.nix {
              inherit
                pkgs
                horizonDefinition
                exchange
                ;
              launch = launchWithFixtureEffects;
              package = self.packages.${system}.default;
            };

            same-host-activation-recovery = import ./checks/same-host-activation-recovery.nix {
              inherit
                pkgs
                horizonDefinition
                exchange
                ;
              launch = launchWithFixtureEffects;
              package = self.packages.${system}.default;
            };

            # An actual owner request drives the real daemon through Nix/SSH into
            # a same-host `test` candidate which replaces `lojix.service`. The
            # successor must expose both typed sockets, terminalize this exact
            # TestActivation, and leave the persistent system profile unchanged.
            # Nix and SSH are the only fake effect boundaries.
            same-host-test-activation =
              let
                package = self.packages.${system}.default;
                candidate = pkgs.writeShellScriptBin "switch-to-configuration" ''
                  if [ "$1" = test ]; then
                    : > /run/lojix-testactivation-candidate-entered
                    systemctl restart lojix.service
                  fi
                '';
                fake-nix = pkgs.writeShellScriptBin "nix" ''
                  printf '%s\n' "$@" > /run/lojix-fake-nix-argv
                  case "$1" in
                    flake) printf '%s\n' '{"url":"github:fixture-owner/fixture-flake?ref=main","locked":{"rev":"0123456789abcdef0123456789abcdef01234567"}}' ;;
                    eval) printf '%s\n' '/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-lojix-test-candidate.drv' ;;
                    build) printf '%s\n' '${candidate}' ;;
                    copy) exit 0 ;;
                    *) exit 89 ;;
                  esac
                '';
                fake-ssh = pkgs.writeShellScriptBin "ssh" ''
                  for argument in "$@"; do command="$argument"; done
                  exec /bin/sh -c "$command"
                '';
              in
              pkgs.testers.nixosTest {
                name = "lojix-same-host-test-activation";
                nodes.machine = { ... }: {
                  environment.systemPackages = [
                    package
                    fake-nix
                    fake-ssh
                    candidate
                  ];
                  systemd.services.lojix = {
                    wantedBy = [ "multi-user.target" ];
                    serviceConfig = {
                      ExecStart = "${launchWithFixtureEffects} None";
                      Restart = "always";
                      KillMode = "control-group";
                      StateDirectory = "lojix";
                      Environment = "PATH=${
                        pkgs.lib.makeBinPath [
                          fake-nix
                          fake-ssh
                          pkgs.systemd
                          pkgs.coreutils
                          candidate
                        ]
                      }";
                    };
                    preStart = ''
                      install -m 0644 ${horizonDefinition}/horizon-definition.datom /var/lib/lojix/horizon-definition.datom
                    '';
                  };
                };
                testScript = ''
                  start_all()
                  machine.wait_for_unit("lojix.service")
                  machine.wait_until_succeeds("test -S /run/lojix/ordinary.sock && test -S /run/lojix/meta.sock")
                  # The composed fixture is read back through lojix's own
                  # Horizon reader before anything else runs: a definition the
                  # pinned horizon-lib refuses fails here, named, rather than
                  # sitting inert in a Direct-mode request that never reads it.
                  machine.succeed("${package}/bin/lojix-write-configuration 'ConfigurationWriteRequest.{/run/fixture-lojix/ordinary.sock 432 /run/fixture-lojix/owner.sock 384 /var/lib/fixture-lojix /var/lib/fixture-lojix/configured-lojix-store.db fixture-daemon TestDefaults.{fixture-cluster atlas Hermetic github:fixture-owner/fixture-flake x86_64-linux checks.fixture-a /var/lib/lojix/horizon-definition.datom} /run/lojix-fixture-startup.rkyv}' | grep -F 'ConfigurationWritten.'")
                  machine.succeed("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'Configure.{ /run/lojix/ordinary.sock 432 /run/lojix/meta.sock 384 /var/lib/lojix atlas NoTestDefaults }' | grep -F Configured")
                  machine.succeed("systemctl restart lojix.service")
                  machine.wait_for_unit("lojix.service")
                  machine.wait_until_succeeds("test -S /run/lojix/ordinary.sock && test -S /run/lojix/meta.sock")
                  # A new store has no target tool; the owner sets each to the path this
                  # machine has and reads them back.
                  for tool, name in [("SystemdRun", "systemd-run"), ("Bash", "bash")]:
                      machine.succeed("${exchange.assignment} LOJIX_OWNER_SOCKET=/run/lojix/meta.sock ${package}/bin/lojix-meta 'SetTargetTool." + tool + "./run/current-system/sw/bin/" + name + "' | grep -F TargetToolSet.")
                  tools = machine.succeed("${exchange.assignment} LOJIX_OWNER_SOCKET=/run/lojix/meta.sock ${package}/bin/lojix-meta ReadTargetTools").strip()
                  assert tools == "TargetToolsRead.{ Some./run/current-system/sw/bin/systemd-run Some./run/current-system/sw/bin/bash None None None }", tools
                  profile_before = machine.succeed("readlink -f /nix/var/nix/profiles/system").strip()
                  predecessor_invocation = machine.succeed("systemctl show lojix.service --property=InvocationID --value").strip()
                  machine.succeed("${exchange.assignment} LOJIX_OWNER_SOCKET=/run/lojix/meta.sock ${package}/bin/lojix-meta 'Deploy.{ fixture-cluster atlas BaseHost /var/lib/lojix/horizon-definition.datom NoSecrets github:fixture-owner/fixture-flake?ref=main { ssh-ng://fixture-copy.invalid fixture-login@fixture-activate.invalid } Direct { checks.fixture-a } TestActivation ResolveAndRecord None [] }' >/run/lojix-admission")
                  machine.log(machine.succeed("cat /run/lojix-admission"))
                  machine.log(machine.succeed("cat /run/lojix-fake-nix-argv"))
                  machine.succeed("grep -F 'DeployAccepted.' /run/lojix-admission")
                  machine.wait_until_succeeds("test -e /run/lojix-testactivation-candidate-entered")
                  machine.wait_until_succeeds("test \"$(systemctl show lojix.service --property=InvocationID --value)\" != '" + predecessor_invocation + "'")
                  machine.wait_for_unit("lojix.service")
                  machine.wait_until_succeeds("test -S /run/lojix/ordinary.sock && test -S /run/lojix/meta.sock")
                  machine.succeed("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'QueryGenerations.ByDeployment.{ 1 }' >/run/lojix-deployment-before-wait")
                  machine.log(machine.succeed("cat /run/lojix-deployment-before-wait"))
                  machine.log(machine.succeed("journalctl -u lojix.service --since '2 minutes ago' --no-pager"))
                  machine.wait_until_succeeds("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'QueryGenerations.ByDeployment.{ 1 }' | grep -Fq Succeeded")
                  machine.succeed("${exchange.assignment} LOJIX_ORDINARY_SOCKET=/run/lojix/ordinary.sock ${package}/bin/lojix 'QueryGenerations.ByDeployment.{ 1 }' >/run/lojix-deployment")
                  machine.succeed("grep -Fq Succeeded /run/lojix-deployment")
                  assert profile_before == machine.succeed("readlink -f /nix/var/nix/profiles/system").strip()
                '';
              };
          };
      };

      # Runs test binaries of a member's test build from a writable copy of
      # its source, the directory cargo runs tests in. The tests start
      # `dbus-daemon`, so it is on the check's PATH with the config the tests
      # read; util-linux is there for the `setsid` the bounded-effect runner
      # starts every external command with.
      # Compiles nothing. `names` are the test binaries to run, each a name
      # or a glob over the test build's binaries: [ "*" ] runs them all.
      environment =
        pkgs: label: tests: names: flags: programs:
        pkgs.runCommand "check-${label}"
          {
            passthru = { inherit tests; };
            nativeBuildInputs = [
              pkgs.dbus
              pkgs.util-linux
            ]
            ++ programs;
            LOJIX_TEST_DBUS_SESSION_CONFIG = "${pkgs.dbus}/share/dbus-1/session.conf";
          }
          ''
            cp -r ${tests.src} "$NIX_BUILD_TOP/source"
            chmod -R u+w "$NIX_BUILD_TOP/source"
            mkdir -p "$(cat ${tests}/target-tmpdir)"
            cd "$NIX_BUILD_TOP/source"
            binaries=(${lib.concatMapStringsSep " " (name: "${tests}/tests/${name}") names})
            for binary in "''${binaries[@]}"; do
              echo "running $(basename "$binary")"
              "$binary" ${lib.escapeShellArgs flags}
            done
            touch $out
          '';
    in
    {
      packages = lib.mapAttrs (system: packages: workspace.packages.${system} // packages) composed;
      inherit (workspace) checks;

      apps = lib.genAttrs base.lib.systems (system: {
        lojix-bootstrap = {
          type = "app";
          program = "${self.packages.${system}.lojix-bootstrap}/bin/lojix-bootstrap";
        };
      });

      formatter = lib.genAttrs base.lib.systems (system: base.lib.contexts.${system}.pkgs.nixfmt);

      devShells = lib.mapAttrs (
        system: shells:
        let
          pkgs = base.lib.contexts.${system}.pkgs;
        in
        {
          default = pkgs.mkShell {
            inputsFrom = [ shells.default ];
            packages = [
              pkgs.jujutsu
              pkgs.strace
            ];
          };
        }
      ) workspace.devShells;
    };
}
