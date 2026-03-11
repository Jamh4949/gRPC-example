# 🚗 RideService — Demo gRPC en Go

> **Autor:** Jose Martínez · Materia DS3
> Demuestra los **4 patrones de comunicación** de gRPC usando un microservicio de transporte tipo Uber.

---

## Patrones demostrados

| # | Tipo | RPC | Descripción |
|---|------|-----|-------------|
| 1 | **Unary** | `RequestRide` | 1 request → 1 response (como REST) |
| 2 | **Server Streaming** | `TrackRide` | 1 request → flujo de GPS en tiempo real |
| 3 | **Client Streaming** | `RecordRoute` | Flujo de coordenadas → 1 resumen final |
| 4 | **Bidi Streaming** | `RideChat` | Chat simultáneo cliente ↔ servidor |

---

## Estructura del proyecto

```
gRPC-example/
├── proto/
│   └── ride.proto          ← Definición del servicio (fuente de verdad)
├── pb/                     ← Código Go generado por protoc (NO editar)
│   ├── ride.pb.go
│   └── ride_grpc.pb.go
├── server/
│   └── main.go             ← Implementación del servidor
├── client/
│   └── main.go             ← Cliente demo con pausas para presentación
├── go.mod
└── README.md
```

---

## Requisitos previos

- **Go 1.21+** → https://go.dev/dl/
- **protoc** (compilador de Protocol Buffers) — ver instalación abajo
- **Plugins de protoc para Go**

---

## Paso 1 — Instalar `protoc`

### Windows (Git Bash / PowerShell)

1. Descarga el binario desde GitHub Releases:
   https://github.com/protocolbuffers/protobuf/releases
   Busca el archivo `protoc-XX.X-win64.zip`

2. Extrae el ZIP y copia `bin/protoc.exe` a una carpeta en tu `PATH`
   (por ejemplo `C:\tools\protoc\bin`) y agrega esa carpeta al `PATH`
   del sistema en Variables de Entorno.

3. Verifica la instalación:
   ```bash
   protoc --version
   # libprotoc 27.x
   ```

### macOS

```bash
brew install protobuf
```

### Linux (Ubuntu/Debian)

```bash
sudo apt update && sudo apt install -y protobuf-compiler
```

---

## Paso 2 — Instalar plugins de protoc para Go

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

Asegúrate de que `$GOPATH/bin` (o `$HOME/go/bin`) esté en tu `PATH`:

```bash
# Linux / macOS / Git Bash
export PATH="$PATH:$(go env GOPATH)/bin"

# Windows PowerShell
$env:PATH += ";$(go env GOPATH)\bin"
```

---

## Paso 3 — Compilar el archivo `.proto`

Este comando lee `proto/ride.proto` y genera los archivos Go en `pb/`:

```bash
protoc \
  --proto_path=proto \
  --go_out=pb \
  --go_opt=paths=source_relative \
  --go-grpc_out=pb \
  --go-grpc_opt=paths=source_relative \
  ride.proto
```

Deberían aparecer dos archivos nuevos:
- `pb/ride.pb.go` — estructuras de mensajes (Request, Response, etc.)
- `pb/ride_grpc.pb.go` — interfaces y stubs del servicio

---

## Paso 4 — Instalar dependencias Go

```bash
go mod tidy
```

Esto descarga `google.golang.org/grpc` y `google.golang.org/protobuf`
y genera el archivo `go.sum`.
> **Nota:** ejecutar `go mod tidy` **después** de generar los archivos proto,
> ya que el código Go los importa.

---

## Paso 5 — Ejecutar el demo

Abre **dos terminales** en la raíz del proyecto.

### Terminal 1 — Servidor

```bash
go run server/main.go
```

Verás el banner del servidor y quedará escuchando en `:50051`.

### Terminal 2 — Cliente

```bash
go run client/main.go
```

El cliente ejecuta los 4 demos **secuencialmente** y pausa
en cada transición para que puedas explicar el patrón antes de continuar.
Presiona **Enter** para avanzar al siguiente demo.

---

## Flujo esperado del cliente

```
╔══════════════════════════════════════╗
║ DEMO 1/4  UNARY RPC                  ║
║ RequestRide — 1 solicitud → 1 resp.  ║
╚══════════════════════════════════════╝
  [CLIENT →] RequestRide( pasajero="Alex Estudiante" )
  [CLIENT ←] Viaje CONFIRMADO
  [CLIENT ←]   Ride ID : RIDE-3742
  [CLIENT ←]   Conductor: Carlos Mamani
  ...

  ⏸  Continuar al Demo 2  [Presiona Enter]

╔══════════════════════════════════════╗
║ DEMO 2/4  SERVER STREAMING           ║
║ TrackRide — 1 solicitud → flujo GPS  ║
╚══════════════════════════════════════╝
  [CLIENT ←] [15:01:02] [████████░░░░░░░░░░░░]  40%  En ruta - 40% completado
  ...
```

---

## Referencia rápida de comandos

```bash
# 1. Entrar al proyecto
cd gRPC-example

# 2. Generar código desde el proto  ← PRIMERO
protoc --proto_path=proto \
       --go_out=pb --go_opt=paths=source_relative \
       --go-grpc_out=pb --go-grpc_opt=paths=source_relative \
       ride.proto

# 3. Instalar dependencias Go       ← DESPUÉS del proto
go mod tidy

# 4. Servidor (terminal 1)
go run server/main.go

# 5. Cliente (terminal 2)
go run client/main.go
```
