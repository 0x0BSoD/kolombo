{
  description = "Kolombo - a terminal UI for exploring a Kubernetes cluster";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { self, nixpkgs }:
    let
      forAllSystems = nixpkgs.lib.genAttrs [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      pkgsFor = system: nixpkgs.legacyPackages.${system};
    in
    {
      packages = forAllSystems (system: rec {
        kolombo = (pkgsFor system).callPackage ./nix/package.nix { };
        default = kolombo;
      });

      homeManagerModules.default = import ./nix/home-manager.nix self;

      formatter = forAllSystems (system: (pkgsFor system).nixfmt);
    };
}
