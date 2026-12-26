self:
{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.programs.kolombo;
  yaml = pkgs.formats.yaml { };
in
{
  options.programs.kolombo = {
    enable = lib.mkEnableOption "Kolombo, a terminal UI for Kubernetes";

    package = lib.mkOption {
      type = lib.types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
      defaultText = lib.literalExpression "kolombo.packages.\${system}.default";
      description = "The Kolombo package to install.";
    };

    settings = lib.mkOption {
      inherit (yaml) type;
      default = { };
      example = lib.literalExpression ''
        {
          aliases.dp = "deployments";
          plugins = [
            {
              name = "stern logs";
              scopes = [ "pods" ];
              command = "stern";
              args = [ "--context" "{context}" "-n" "{namespace}" "{name}" ];
            }
          ];
        }
      '';
      description = "Written to {file}`$XDG_CONFIG_HOME/kolombo/config.yaml`.";
    };
  };

  config = lib.mkIf cfg.enable {
    home.packages = [ cfg.package ];

    # Only this file: Kolombo writes its state and saved files into the same directory.
    xdg.configFile."kolombo/config.yaml" = lib.mkIf (cfg.settings != { }) {
      source = yaml.generate "kolombo-config.yaml" cfg.settings;
    };
  };
}
