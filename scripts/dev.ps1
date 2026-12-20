param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet("up", "down", "run", "test", "lint", "tidy", "migrate")]
    [string]$Target
)

$ErrorActionPreference = "Stop"
$ComposeFile = "deploy/docker-compose.yml"

switch ($Target) {
    "up" {
        docker compose -f $ComposeFile up -d --wait
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
    "down" {
        docker compose -f $ComposeFile down
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
    "run" {
        go run ./cmd/routesync
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
    "test" {
        go test -v ./...
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
    "lint" {
        go vet ./...
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        $unformatted = gofmt -l .
        if ($unformatted) {
            Write-Host "gofmt needed on:"
            Write-Host $unformatted
            exit 1
        }
    }
    "tidy" {
        go mod tidy
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
    "migrate" {
        go run ./cmd/migrate up
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
}
