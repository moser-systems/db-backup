# Nomad job: db-backup runs as a long-lived service (not a batch job).
# Secrets live in the Nomad variable "nomad/jobs/db-backup" with keys:
#   mariadb_password, postgres_password, s3_access_key, s3_secret_key, ftp_password, admin_hash
#   (admin_hash: output of `db-backup hash-password`)
#   nomad var put nomad/jobs/db-backup mariadb_password=... postgres_password=... \
#       s3_access_key=... s3_secret_key=... ftp_password=... admin_hash=...
#   Optional: api_token / metrics_token (>= 16 chars each); add them to the secrets template
#   below as API_TOKEN / METRICS_TOKEN and uncomment the matching lines under `auth:`.
#
# Only ONE db-backup instance may write a store (one bucket/path/directory): no canary,
# no rolling overlap (old and new allocation running together), no second environment on the
# same bucket/path. Keep `count = 1` and do not add an `update { canary = ... }` block.
job "db-backup" {
  datacenters = ["dc1"]
  type        = "service"

  group "db-backup" {
    count = 1

    network {
      port "http" {
        to = 8080
      }
    }

    # Cache lives in the alloc dir (ephemeral). If it is lost the server rebuilds
    # the status from the backup targets.
    ephemeral_disk {
      size = 300
    }

    service {
      name     = "db-backup"
      port     = "http"
      provider = "consul" # use "nomad" for Nomad-native service discovery
      # Tags for Prometheus Consul discovery. The scrape job MUST set honor_labels: true
      # (see deploy/prometheus/scrape.yml), otherwise the `job` label of our series is
      # renamed to `exported_job` and the DbBackupMissing alert silently breaks.
      tags     = ["prometheus", "metrics", "prometheus.path=/metrics"]

      check {
        type     = "http"
        path     = "/healthz"
        interval = "30s"
        timeout  = "5s"
      }
    }

    task "server" {
      driver = "docker"

      config {
        image = "ghcr.io/moser-systems/db-backup:latest" # pin a version tag (e.g. :1.2) in production
        ports = ["http"]
        volumes = [
          "local/config.yaml:/etc/db-backup/config.yaml:ro",
        ]
      }

      env {
        DB_BACKUP_CONFIG = "/etc/db-backup/config.yaml"
      }

      # Non-secret config. `$${VAR}` is HCL escaping: the rendered file contains `${VAR}`,
      # which db-backup resolves from the environment set by the secrets template below.
      # The cache sits in the alloc dir (/alloc/data in the container); make sure uid 10001
      # can write there (otherwise adjust permissions or set the task `user`).
      template {
        destination = "local/config.yaml"
        data = <<-EOT
          server:
            listen: 0.0.0.0:8080
            timezone: Europe/Zurich
            cache_path: /alloc/data/state.sqlite
          auth:
            username: admin
            password_hash: $${DB_BACKUP_ADMIN_HASH}
            # api_token: $${API_TOKEN}         # >= 16 chars; Bearer token for /api/v1/*
            # metrics_token: $${METRICS_TOKEN} # >= 16 chars; if set, /metrics requires it
          targets:
            s3-main:
              type: s3
              endpoint: https://s3.example.com
              bucket: db-backups
              access_key: $${S3_ACCESS_KEY}
              secret_key: $${S3_SECRET_KEY}
            offsite-ftp:
              type: ftp
              host: ftp.example.com
              tls: true
              path: /db-backup
              user: backup
              password: $${FTP_PASSWORD}
          servers:
            mariadb-main:
              type: mariadb
              host: mariadb.service.consul
              user: backup
              password: $${MARIADB_PASSWORD}
            postgres-main:
              type: postgresql
              host: postgres.service.consul
              user: backup
              password: $${POSTGRES_PASSWORD}
          jobs:
            - name: mariadb-all
              server: mariadb-main
              databases: "*"
              targets: [s3-main, offsite-ftp]
            - name: postgres-all
              server: postgres-main
              databases: "*"
              schedule: "30 2 * * *"
              targets: [s3-main, offsite-ftp]
        EOT
      }

      # Secrets from Nomad variables -> environment.
      template {
        destination = "secrets/db-backup.env"
        env         = true
        data        = <<-EOT
          {{ with nomadVar "nomad/jobs/db-backup" }}
          MARIADB_PASSWORD={{ .mariadb_password }}
          POSTGRES_PASSWORD={{ .postgres_password }}
          S3_ACCESS_KEY={{ .s3_access_key }}
          S3_SECRET_KEY={{ .s3_secret_key }}
          FTP_PASSWORD={{ .ftp_password }}
          DB_BACKUP_ADMIN_HASH={{ .admin_hash }}
          {{ end }}
        EOT
      }

      resources {
        cpu    = 500
        memory = 512
      }
    }
  }
}
