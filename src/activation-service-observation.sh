# These are NixOS switch-to-configuration's unfinished service work lists.
service_work=/run/nixos
if [ -d "$service_work" ] && ! [ -x "$service_work" ]; then
  : # No statement about absence is possible without directory search access.
elif [ -e "$service_work/start-list" ] ||
     [ -e "$service_work/restart-list" ] ||
     [ -e "$service_work/reload-list" ]; then
  printf 'SERVICES-FINISHED\tno\n'
else
  printf 'SERVICES-FINISHED\tyes\n'
fi
