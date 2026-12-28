#!/bin/sh
# Reserve CPUs 8-15,24-31 while a benchmark runs.
set -eu
dir=${1:-/etc/nixos}
cp /home/ethanw/scarlet-bench/scarlet-bench-cpus.nix /home/ethanw/scarlet-bench/scarlet-bench-cpus.sh "$dir/"
grep -q scarlet-bench-cpus.nix "$dir/configuration.nix" || \
  sed -i "s|^\( *\)./hardware-configuration.nix|&\n\1./scarlet-bench-cpus.nix|" "$dir/configuration.nix"
[ "$dir" = /etc/nixos ] || exit 0
git -C "$dir" --no-pager diff
sudo nixos-rebuild switch
systemctl --no-pager status scarlet-bench-cpus | head -5
