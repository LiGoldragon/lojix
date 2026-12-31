# Links, loader and firmware are read in one node observation. The boot-once
# unit is inspected before the selection can be used as fallback evidence.
boot_observation() {
  if [ -n "$boot_once_unit" ]; then
    unit=$(systemctl show --no-pager -p LoadState -p ActiveState -p SubState "$boot_once_unit" 2>/dev/null) || :
    state=$(printf '%s\n' "$unit" | sed -n 's/^ActiveState=//p')
    case "$state" in
      activating|reloading|deactivating|refreshing)
        printf 'BOOT-UNIT-WORKING\tyes\n'; return 0 ;;
      active)
        case "$unit" in
          *SubState=exited*) printf 'BOOT-UNIT-WORKING\tno\n' ;;
          *) printf 'BOOT-UNIT-WORKING\tyes\n'; return 0 ;;
        esac ;;
      inactive|failed) printf 'BOOT-UNIT-WORKING\tno\n' ;;
      *) return 0 ;;
    esac
  fi
  loader=/boot/loader
  firmware=/sys/firmware/efi/efivars
  guid=4a67b082-0a4c-41cf-b6c7-440b29bb8c4f
  entries="$loader/entries"
  [ -r "$loader/loader.conf" ] && [ -r "$entries" ] || return 0

  firmware_entry() {
    variable="$firmware/$1-$guid"
    [ -e "$variable" ] || return 0
    [ -r "$variable" ] || return 1
    raw=$(od -An -v -j 4 -tu2 --endian=little "$variable") || return 1
    printf '%s\n' "$raw" | awk '{
      for (i = 1; i <= NF; i++) {
        if ($i == 0) exit
        if ($i < 32 || $i > 126) exit 1
        printf "%c", $i
      }
    }'
  }
  if [ -e "$firmware/LoaderInfo-$guid" ]; then
    default=$(firmware_entry LoaderEntryDefault) || return 0
    preferred=$(firmware_entry LoaderEntryPreferred) || return 0
    oneshot=$(firmware_entry LoaderEntryOneShot) || return 0
  elif [ ! -e /sys/firmware/efi ]; then
    # Legacy boot: bootctl does not reconcile firmware variables here.
    default='' preferred='' oneshot=''
  else
    # On EFI, absence of LoaderInfo does not prove that every override is unset.
    return 0
  fi

  boot_closure() (
    entry=$(boot_entry_file "$entries" "$1" "$2") || exit 1
    awk '$1 == "options" {
      for (i = 2; i <= NF; i++) {
        if ($i ~ /^init=\/nix\/store\/[^/]+\/init$/) {
          print substr($i, 6, length($i) - 10)
          exit
        }
      }
    }' "$entries/$entry"
  )
  selected=$(boot_closure "$preferred" preferred ||
             boot_closure "$(loader_setting "$loader" preferred)" preferred ||
             boot_closure "$default" default ||
             boot_closure "$(loader_setting "$loader" default)" default)
  [ -z "$selected" ] || printf 'PERSISTENT\t%s\n' "$selected"
  if [ -z "$default$preferred$oneshot" ]; then
    printf 'OVERRIDES-CLEARED\tyes\n'
  else
    printf 'OVERRIDES-CLEARED\tno\n'
  fi

  [ -n "$boot_once_unit" ] || return 0
  if [ -z "$oneshot" ]; then
    printf 'ARMED\t-\n'
    # A target that was already booted before this deployment does not prove
    # its one-shot was spent. Require this exact unit's completed arming line
    # in a different kernel boot, not a clock comparison or just its name.
    boot=$(tr -d '-' < /proc/sys/kernel/random/boot_id) || return 0
    armed_on=$(journalctl --quiet --no-pager --output=export --output-fields=_BOOT_ID \
      --grep='^boot-once: oneshot=' --lines=1 "_SYSTEMD_UNIT=$boot_once_unit") || return 0
    armed_on=$(printf '%s\n' "$armed_on" | sed -n 's/^_BOOT_ID=\([0-9a-f]\{32\}\)$/\1/p')
    if [ -n "$armed_on" ] && [ -n "$boot" ]; then
      if [ "$armed_on" != "$boot" ]; then
        printf 'REBOOTED-AFTER-ARMING\tyes\n'
      else
        printf 'REBOOTED-AFTER-ARMING\tno\n'
      fi
    fi
  else
    case "$oneshot" in *'*'*|*'?'*|*'['*) return 0 ;; esac
    selected=$(boot_closure "$oneshot" preferred)
    [ -z "$selected" ] || printf 'ARMED\t%s\n' "$selected"
  fi
}
boot_observation
