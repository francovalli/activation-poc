# Guión de Demo — POC Activación con Apache Kafka

1. **Camino feliz (Fan-out):** Contratar `PLAN DIGITAL` sin fallos (`none`) y observar los 4 eventos en la timeline + correo de bienvenida en Mailhog (`http://localhost:8025`).
2. **Fallo y compensación (Saga coreografiada):** Seleccionar fallo en `provisioning` -> observar `ProvisioningFailed`, `ActivationFailed` y `BillingAccountCancelled` + email de error.
3. **Servicio caído (Offsets y lag):** `docker compose stop notification-service`, crear 3 activaciones, inspeccionar *lag = 3* en Kafka UI (`http://localhost:8080`), levantar el servicio y verificar recepción de los 3 emails.
4. **Escalar consumidores (Consumer groups):** `docker compose up -d --scale billing-service=2` y observar reparto de las 3 particiones en Kafka UI.
5. **Nuevo consumidor (Replay del log):** `docker compose --profile loyalty up -d loyalty-service` y verificar el reprocesamiento desde el offset 0 (`earliest`).
