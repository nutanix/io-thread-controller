FROM docker.io/library/rust:latest

RUN apt update -y
RUN apt install -y libvirt-dev

RUN rustup default stable
RUN rustup component add rustfmt
RUN rustup component add clippy

WORKDIR /io-thread-controller
COPY . .

CMD ["make", "CARGO_FMT_FLAGS=--config wrap_comments=true", "pre-push"]
