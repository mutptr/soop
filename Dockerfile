FROM gcr.io/distroless/static-debian13:nonroot
COPY --chmod=0555 soop /app/soop
WORKDIR /app
EXPOSE 3001
ENTRYPOINT ["/app/soop"]
