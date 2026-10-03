name := "soop"
target := "x86_64-unknown-linux-musl"
host := "laptop"
remote := "~/server"
lan := "10.6.1.1"

build:
    cargo zigbuild --release --target {{target}}

publish: build
    ssh {{host}} "cat > {{remote}}/{{name}}/{{name}}.tmp && mv {{remote}}/{{name}}/{{name}}.tmp {{remote}}/{{name}}/{{name}} && cd {{remote}} && docker compose up -d --build {{name}}" < target/{{target}}/release/{{name}}

# 이 PC의 localhost:21201/21202를 {{lan}}로 연결, Windows portproxy라 재부팅 후에도 유지 (UAC 1회)
map:
    MSYS_NO_PATHCONV=1 sudo cmd /c "for %p in (21201 21202) do @(netsh interface portproxy add v4tov4 listenaddress=127.0.0.1 listenport=%p connectaddress={{lan}} connectport=%p & netsh interface portproxy add v6tov4 listenaddress=::1 listenport=%p connectaddress={{lan}} connectport=%p)"
    netsh interface portproxy show all

unmap:
    MSYS_NO_PATHCONV=1 sudo cmd /c "for %p in (21201 21202) do @(netsh interface portproxy delete v4tov4 listenaddress=127.0.0.1 listenport=%p & netsh interface portproxy delete v6tov4 listenaddress=::1 listenport=%p)"
