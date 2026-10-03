FROM gcr.io/distroless/static-debian13:nonroot

COPY --chmod=0555 soop /app/soop

WORKDIR /app

EXPOSE 21201 21202

ENTRYPOINT ["/app/soop"]
