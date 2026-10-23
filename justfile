name := "soop"
target := "x86_64-unknown-linux-musl"
host := "laptop"
remote := "~/server"

build:
    cargo zigbuild --release --target {{target}}

publish: build
    ssh {{host}} "cat > {{remote}}/{{name}}/{{name}}.tmp && mv {{remote}}/{{name}}/{{name}}.tmp {{remote}}/{{name}}/{{name}} && cd {{remote}} && docker compose up -d --build {{name}}" < target/{{target}}/release/{{name}}
