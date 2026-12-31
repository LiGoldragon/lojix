{
  pkgs,
  package,
  exchange,
  nexusExecutable ? "${package}/bin/lojix-nexus",
}:
let
  directories = pkgs.lib.removeSuffix "\n" (
    builtins.readFile ../fixtures/data/nexus-directories.datom
  );
in
pkgs.writeShellScript "launch-lojix-fixture" ''
  case "${"$"}{NOTIFY_SOCKET-}" in
    "") readiness=None ;;
    @*) readiness="Some.Abstract.«${"$"}{NOTIFY_SOCKET#@}»" ;;
    *) readiness="Some.UnixPath.«$NOTIFY_SOCKET»" ;;
  esac
  unset NOTIFY_SOCKET
  exec ${pkgs.lib.escapeShellArg nexusExecutable} "{ ${directories} $readiness ${exchange.datum} $1 }"
''
