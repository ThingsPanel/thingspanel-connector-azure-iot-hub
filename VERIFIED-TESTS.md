# Verification 2026-12-27 UTC

Go 1.25.5 Linux amd64; SDK v1.1.0, Azure official Event Hubs SDK v2.0.2. Final verification:

- 4 Go tests PASS: broker-provided IoT Hub device identity and scalar payload mapping vs untrusted application property, compatible SAS connection string and actual SDK constructor both with and without EntityPath, SDK health/form checks, managed binding reconciliation.
- Native binary build with -buildvcs=false PASS.
- Compiled binary started, real local health/form HTTP requests PASS.
- Azure AMQP wire, real gateway/cloud account, IoT Hub routed messages, ThingsPanel target runtime broker, signed install and platform acceptance still unverified. This preview is not released support.

First SDK-constructor fixture found EntityPath must not be repeated in the SDK eventHub argument. Fixed validated branch and retested both styles.

```text
=== RUN   TestAzureIdentityAndPayload
--- PASS: TestAzureIdentityAndPayload (0.00s)
=== RUN   TestAzureCompatibleConnectionConfig
--- PASS: TestAzureCompatibleConnectionConfig (0.00s)
=== RUN   TestSDKHealthAndForm
--- PASS: TestSDKHealthAndForm (0.00s)
=== RUN   TestBindingLifecycle
--- PASS: TestBindingLifecycle (0.01s)
PASS
ok  github.com/ThingsPanel/thingspanel-connector-kit/connectors/azure-iot-hub  0.093s
BUILD-PASS
```
