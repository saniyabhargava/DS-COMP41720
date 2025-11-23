# To run, go into scripts folder
# Set execution policy to allow running local scripts: Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
# Run script: .\test_gateway_socket.ps1
# This is only for REST endpoint testing

# URLs
$GATEWAY_URL = "http://localhost:32075/api/gateway"

# Helper function to POST JSON and print response
function Post-Json {
    param (
        [string]$Uri,
        [hashtable]$Body
    )
    $jsonBody = $Body | ConvertTo-Json
    try {
        $response = Invoke-RestMethod -Method Post -Uri $Uri -ContentType "application/json" -Body $jsonBody
        Write-Host "Response from ${Uri}:"
        $response | ConvertTo-Json -Depth 5
    } catch {
        Write-Host "Error calling ${Uri}:"
        $_
    }
}

Write-Host "=== Register Users ==="
Post-Json "$GATEWAY_URL/register" @{ username = "alice"; password = "1234" }
Post-Json "$GATEWAY_URL/register" @{ username = "bob"; password = "1234" }
Post-Json "$GATEWAY_URL/register" @{ username = "carol"; password = "1234" }

Write-Host "=== Login Users ==="
Post-Json "$GATEWAY_URL/login" @{ username = "alice"; password = "1234" }
Post-Json "$GATEWAY_URL/login" @{ username = "bob"; password = "1234" }
