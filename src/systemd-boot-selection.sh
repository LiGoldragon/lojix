# Loader config keys take their last value. This is the generated NixOS
# order: a literal entry ID, or a preferred ID and the nixos-* fallback.
loader_setting() {
  awk -v key="$2" '$1 == key { value = $2 } END { print value }' "$1/loader.conf"
}

# The firmware uses the ID; the entries directory carries the counter in
# the actual file name. Recognize +LEFT or +LEFT-DONE immediately before .conf.
read_boot_entry_name() {
  boot_id="$1"
  exhausted=0
  tries_left=0
  tries_done=0
  case "$1" in
    *+*.conf)
      stem=${1%.conf}
      count=${stem##*+}
      left=${count%%-*}
      case "$left" in ''|*[!0-9]*) return 0 ;; esac
      case "$count" in
        *-*)
          done_count=${count#*-}
          case "$done_count" in ''|*[!0-9]*) return 0 ;; esac
          tries_done=$done_count
          ;;
      esac
      boot_id="${stem%+*}.conf"
      tries_left=$left
      case "$left" in *[1-9]*) ;; *) exhausted=1 ;; esac
      ;;
  esac
}

# Arguments: entries directory, selector, preferred/default tier. Only
# preferred excludes exhausted entries; the default tiers sort them last.
boot_entry_file() (
  [ -n "$2" ] || exit 1
  rows=$(
    for path in "$1"/*.conf; do
      [ -f "$path" ] && [ -r "$path" ] || continue
      name=${path##*/}
      read_boot_entry_name "$name"
      case "$boot_id" in $2) ;; *) continue ;; esac
      [ "$3" != preferred ] || [ "$exhausted" = 0 ] || continue
      # Match the generated entries' ordering: sort key and machine ID
      # ascending, version and ID descending. The version contains the
      # generation number; the hashed filename does not.
      awk -v exhausted="$exhausted" -v id="$boot_id" -v name="$name" \
          -v left="$tries_left" -v done_count="$tries_done" '
        $1 == "sort-key"   { key = $2 }
        $1 == "machine-id" { machine = $2 }
        $1 == "version"    { sub(/^[[:space:]]*version[[:space:]]+/, ""); version = $0 }
        END {
          if (key == "") { machine = ""; version = "" }
          printf "%s\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
            exhausted, key == "", key, machine, version, id, left, done_count, name
        }' "$path"
    done
    :
  )
  [ -n "$rows" ] || exit 1
  printf '%s\n' "$rows" | LC_ALL=C sort -t "$(printf '\t')" \
    -k1,1n -k2,2n -k3,3 -k4,4 -k5,5Vr -k6,6Vr -k7,7nr -k8,8n |
    cut -f9 | sed -n '1p'
)

# Arm BootOnce from the order just written by the candidate, not from any
# previous EFI override. Pass bootctl the stable ID, not the counted path.
arm_boot_once() (
  old=$1
  entries=$2
  preferred=$(loader_setting "${entries%/*}" preferred)
  default=$(loader_setting "${entries%/*}" default)
  read_boot_entry_name "$old"
  old=$boot_id
  if [ -n "$preferred" ]; then
    # BootOnce arms the candidate, not the fallback following an exhausted
    # candidate. LoaderEntryDefault would lose to loader.conf's preferred.
    boot_entry_file "$entries" "$old" preferred >/dev/null || exit 1
    candidate=$preferred
    hold=set-preferred
  else
    candidate=$default
    hold=set-default
  fi
  case "$candidate" in ''|*"*"*|*"?"*|*"["*) exit 1 ;; esac
  name=$(boot_entry_file "$entries" "$candidate" preferred) || exit 1
  read_boot_entry_name "$name"
  new=$boot_id
  [ "$new" != "$old" ] || exit 1
  bootctl "$hold" "$old" || exit
  bootctl set-oneshot "$new" || exit
  printf 'boot-once: oneshot=%s persistent-default=%s (=running generation)\n' "$new" "$old"
)
