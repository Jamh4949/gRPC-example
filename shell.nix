{pkgs ? import (import ./npins).nixpkgs {}}:
with pkgs;
  mkShell {
    packages = [
      nil
      alejandra
      go
      gofumpt
      gopls
      golangci-lint
      protobuf
      protoc-gen-go
    ];
  }
