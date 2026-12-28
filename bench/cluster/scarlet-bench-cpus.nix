# Keep CPUs 8-15 and their SMT siblings 24-31 for the Scarlet benchmark, only
# while a benchmark pod exists. scarlet-bench-cpus.sh has the details.
#   sudo systemctl stop scarlet-bench-cpus    release them and stop watching
#   sudo systemctl start scarlet-bench-cpus   watch again
{ pkgs, ... }:

{
  systemd.services.scarlet-bench-cpus = {
    description = "Reserve CPUs 8-15 and 24-31 while a Scarlet benchmark runs";
    wantedBy = [ "multi-user.target" ];
    path = [ pkgs.systemd pkgs.coreutils ];
    serviceConfig = {
      Restart = "always";
      RestartSec = 5;
    };
    script = builtins.readFile ./scarlet-bench-cpus.sh;
  };
}
