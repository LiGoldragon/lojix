set -eu
profile="$HOME/$3"
directory="${profile%/*}"
mkdir -p -- "$directory"
exec 9>>"$directory/$4"
flock -x 9
"$1" -p "$profile" --set "$2"
