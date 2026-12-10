#!/bin/sh
set -eu

repo_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
output_dir=${1:-"$repo_dir/out/homemonitor"}
go_bin=$(command -v go || true)
if [ -z "$go_bin" ] && [ -x /usr/local/go/bin/go ]; then
	go_bin=/usr/local/go/bin/go
fi
if [ -z "$go_bin" ]; then
	printf 'Go compiler not found on PATH or in /usr/local/go/bin\n' >&2
	exit 1
fi
mkdir -p "$output_dir/web" "$output_dir/configs" "$output_dir/deploy"
output_dir=$(CDPATH= cd -- "$output_dir" && pwd)
(cd "$repo_dir/web" && npm ci --ignore-scripts && npm run check && npm run build)
cp -a "$repo_dir/web/dist/." "$output_dir/web/"
cp "$repo_dir/configs/collectors.example.yaml" "$output_dir/configs/"
cp "$repo_dir"/deploy/*.example "$output_dir/deploy/"
(cd "$repo_dir" && CGO_ENABLED=0 "$go_bin" build -trimpath -ldflags='-s -w' -o "$output_dir/homemonitor" ./cmd/homemonitor)
chmod 0755 "$output_dir/homemonitor"
printf 'Release built at %s\n' "$output_dir"
