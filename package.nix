{
  rustPlatform,
  lib,
  pkg-config,
  aws-lc,
  cacert,
}:

rustPlatform.buildRustPackage {
  pname = "stremio-season-cache";
  version = "0.1.0";
  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./Cargo.toml
      ./Cargo.lock
      ./src
    ];
  };
  cargoLock.lockFile = ./Cargo.lock;
  nativeBuildInputs = [ pkg-config ];
  buildInputs = [ aws-lc ];
  # The HTTP client needs a trust store even in the loopback test.
  nativeCheckInputs = [ cacert ];
  meta.mainProgram = "stremio-season-cache";
  meta.license = lib.licenses.mit;
}
