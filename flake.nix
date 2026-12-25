{
  description = "workers-blood PoC: freestanding Blood wasm32 on Cloudflare Workers";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { self, nixpkgs }:
    let
      systems = [ "aarch64-darwin" "x86_64-darwin" "aarch64-linux" "x86_64-linux" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = [
            pkgs.llvmPackages.clang-unwrapped
            pkgs.lld
            pkgs.nodejs
          ];
          shellHook = ''
            export BLOOD_CC="$(command -v clang)"
            export BLOOD_WASM_LD="$(command -v wasm-ld)"
          '';
        };
      });
    };
}
