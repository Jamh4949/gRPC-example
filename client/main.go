// =============================================================
//  client/main.go  –  Cliente demostrativo del RideService
//
//  Ejecuta secuencialmente los 4 patrones de gRPC con pausas
//  interactivas para facilitar la explicacion en vivo.
//
//  Ejecutar: go run client/main.go
// =============================================================

package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"time"

	pb "grpc-demo/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ─── Paleta de colores ────────────────────────────────────────────────────────
const (
	reset   = "\033[0m"
	bold    = "\033[1m"
	red     = "\033[31m"
	green   = "\033[32m"
	yellow  = "\033[33m"
	blue    = "\033[34m"
	magenta = "\033[35m"
	cyan    = "\033[36m"
	white   = "\033[37m"
)

var stdin = bufio.NewReader(os.Stdin)

// ─── Helpers visuales ─────────────────────────────────────────────────────────
func header(num int, title, subtitle string) {
	bar := "══════════════════════════════════════════════════════"
	fmt.Printf("\n"+blue+bold+
		"╔%s╗\n"+
		"║  DEMO %d/4 %-44s║\n"+
		"║  %-52s║\n"+
		"╚%s╝"+reset+"\n\n",
		bar, num, title, subtitle, bar)
}

func logSend(format string, a ...any) {
	fmt.Printf(cyan+"  [CLIENT →] "+reset+format+"\n", a...)
}

func logRecv(format string, a ...any) {
	fmt.Printf(green+"  [CLIENT ←] "+reset+format+"\n", a...)
}

func logChat(sender, msg string) {
	var color string
	if sender == "Pasajero" {
		color = yellow
	} else {
		color = magenta
	}
	fmt.Printf("  "+color+bold+"[%s]"+reset+" %s\n", sender, msg)
}

func pause(prompt string) {
	fmt.Printf("\n"+yellow+bold+"  ⏸  %s"+reset+"  [Presiona Enter]\n", prompt)
	stdin.ReadString('\n')
}

func separator() {
	fmt.Println(white + "  ────────────────────────────────────────────────────" + reset)
}

// =============================================================
//  DEMO 1 – UNARY RPC: RequestRide
// =============================================================
func demoUnary(client pb.RideServiceClient) string {
	header(1, "UNARY RPC", "RequestRide — 1 solicitud → 1 respuesta")

	fmt.Println(white + "  Concepto:" + reset)
	fmt.Println("  El cliente envía UN mensaje y espera UNA sola respuesta.")
	fmt.Println("  Igual que una llamada HTTP/REST normal.")
	pause("Demostrar RequestRide")

	req := &pb.RideRequest{
		PassengerName: "Alex Estudiante",
		Origin:        &pb.Coordinate{Latitude: -16.5000, Longitude: -68.1500},
		Destination:   &pb.Coordinate{Latitude: -16.5200, Longitude: -68.1300},
	}

	logSend("RequestRide( pasajero=%q )", req.PassengerName)
	logSend("  Origen  → lat:%.4f  lng:%.4f", req.Origin.Latitude, req.Origin.Longitude)
	logSend("  Destino → lat:%.4f  lng:%.4f", req.Destination.Latitude, req.Destination.Longitude)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.RequestRide(ctx, req)
	if err != nil {
		log.Fatalf(red+"Error en RequestRide: %v"+reset, err)
	}

	separator()
	logRecv(bold+"Viaje CONFIRMADO"+reset)
	logRecv("  Ride ID   : "+bold+"%s"+reset, resp.RideId)
	logRecv("  Conductor : %s", resp.DriverName)
	logRecv("  Vehículo  : %s", resp.Vehicle)
	logRecv("  ETA       : %d minutos", resp.EstimatedMinutes)
	logRecv("  Estado    : "+green+"%s"+reset, resp.Status)

	fmt.Printf("\n"+green+bold+"  ✓ Unary RPC exitoso — viaje %s creado\n"+reset, resp.RideId)
	return resp.RideId
}

// =============================================================
//  DEMO 2 – SERVER STREAMING: TrackRide
// =============================================================
func demoServerStream(client pb.RideServiceClient, rideID string) {
	header(2, "SERVER STREAMING", "TrackRide — 1 solicitud → flujo continuo de respuestas")

	fmt.Println(white + "  Concepto:" + reset)
	fmt.Println("  El cliente hace UNA solicitud pero el servidor responde con")
	fmt.Println("  MÚLTIPLES mensajes (stream) — ideal para datos en tiempo real.")
	pause("Demostrar TrackRide")

	logSend("TrackRide( ride_id=%q )", rideID)
	fmt.Println()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := client.TrackRide(ctx, &pb.TrackRequest{RideId: rideID})
	if err != nil {
		log.Fatalf(red+"Error abriendo stream TrackRide: %v"+reset, err)
	}

	for {
		update, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatalf(red+"Error recibiendo GPS: %v"+reset, err)
		}

		bar := buildProgressBar(int(update.ProgressPercent), 20)
		logRecv("[%s] %s  %.0f km/h  %s",
			update.Timestamp,
			bar,
			update.SpeedKmh,
			update.Status,
		)
	}

	fmt.Println("\n" + green+bold + "  ✓ Server Streaming completo — GPS tracking finalizado" + reset)
}

// buildProgressBar genera una barra visual de progreso
func buildProgressBar(pct, width int) string {
	filled := pct * width / 100
	bar := "["
	for i := 0; i < width; i++ {
		if i < filled {
			bar += green + "█" + reset
		} else {
			bar += white + "░" + reset
		}
	}
	bar += fmt.Sprintf("] %3d%%", pct)
	return bar
}

// =============================================================
//  DEMO 3 – CLIENT STREAMING: RecordRoute
// =============================================================
func demoClientStream(client pb.RideServiceClient) {
	header(3, "CLIENT STREAMING", "RecordRoute — flujo de solicitudes → 1 respuesta final")

	fmt.Println(white + "  Concepto:" + reset)
	fmt.Println("  El cliente envía MÚLTIPLES mensajes en stream y el servidor")
	fmt.Println("  solo responde UNA VEZ al final (cuando el cliente cierra el stream).")
	pause("Demostrar RecordRoute")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := client.RecordRoute(ctx)
	if err != nil {
		log.Fatalf(red+"Error abriendo stream RecordRoute: %v"+reset, err)
	}

	// Waypoints del trayecto del conductor
	waypoints := []struct{ lat, lng float64 }{
		{-16.5040, -68.1454},
		{-16.5055, -68.1442},
		{-16.5068, -68.1430},
		{-16.5082, -68.1417},
		{-16.5096, -68.1403},
		{-16.5110, -68.1388},
		{-16.5122, -68.1373},
		{-16.5135, -68.1357},
	}

	logSend("Enviando %d puntos de ruta al servidor…", len(waypoints))
	fmt.Println()

	for i, wp := range waypoints {
		pt := &pb.RoutePoint{
			Position:  &pb.Coordinate{Latitude: wp.lat, Longitude: wp.lng},
			Timestamp: time.Now().Format("15:04:05"),
		}
		if err := stream.Send(pt); err != nil {
			log.Fatalf(red+"Error enviando punto: %v"+reset, err)
		}
		logSend("Punto #%02d enviado → (%.4f, %.4f)", i+1, wp.lat, wp.lng)
		time.Sleep(600 * time.Millisecond)
	}

	// Cerrar el stream y recibir la única respuesta del servidor
	summary, err := stream.CloseAndRecv()
	if err != nil {
		log.Fatalf(red+"Error recibiendo resumen: %v"+reset, err)
	}

	separator()
	logRecv(bold + "Resumen del trayecto:" + reset)
	logRecv("  Distancia total : "+bold+"%.3f km"+reset, summary.TotalKm)
	logRecv("  Puntos grabados : %d", summary.TotalPoints)
	logRecv("  Duración        : %s", summary.Duration)
	logRecv("  Velocidad prom. : %.0f km/h", summary.AvgSpeedKmh)

	fmt.Println("\n" + green+bold + "  ✓ Client Streaming completo — trayecto registrado" + reset)
}

// =============================================================
//  DEMO 4 – BIDIRECTIONAL STREAMING: RideChat
// =============================================================
func demoBidiStream(client pb.RideServiceClient) {
	header(4, "BIDI STREAMING", "RideChat — flujo bidireccional simultáneo")

	fmt.Println(white + "  Concepto:" + reset)
	fmt.Println("  AMBOS extremos (cliente y servidor) envían mensajes")
	fmt.Println("  SIMULTÁNEAMENTE usando goroutines independientes.")
	fmt.Println("  Es el patrón más potente — ideal para chats, juegos, etc.")
	pause("Demostrar RideChat")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := client.RideChat(ctx)
	if err != nil {
		log.Fatalf(red+"Error abriendo stream RideChat: %v"+reset, err)
	}

	// Mensajes que enviará el pasajero
	passengerLines := []string{
		"Hola! Ya estoy listo, estoy frente al edificio verde.",
		"Ok, ¿puedes tomar la ruta por Av. Arce? Hay menos tráfico.",
		"Hay un desvío en la calle Loayza, avísame.",
		"Perfecto, te veo. Soy el de la mochila azul.",
		"Llegamos, muchas gracias! Viaje 5 estrellas.",
	}

	var wg sync.WaitGroup
	wg.Add(2)

	// ── Goroutine 1: enviar mensajes del pasajero ──────────────
	go func() {
		defer wg.Done()
		for _, line := range passengerLines {
			msg := &pb.ChatMessage{
				Sender:    "Pasajero",
				Message:   line,
				Timestamp: time.Now().Format("15:04:05"),
			}
			if err := stream.Send(msg); err != nil {
				return
			}
			logChat("Pasajero", line)
			time.Sleep(1200 * time.Millisecond) // pausa para que se vea el intercambio
		}
		stream.CloseSend() // señal de fin al servidor
	}()

	// ── Goroutine 2: recibir respuestas del conductor ──────────
	go func() {
		defer wg.Done()
		for {
			msg, err := stream.Recv()
			if err == io.EOF {
				return
			}
			if err != nil {
				return
			}
			logChat("Conductor", msg.Message)
		}
	}()

	wg.Wait() // esperar que ambas goroutines terminen

	fmt.Println("\n" + green+bold + "  ✓ Bidi Streaming completo — chat finalizado" + reset)
}

// =============================================================
//  MAIN
// =============================================================
func main() {
	// Banner de inicio
	fmt.Println()
	fmt.Println(cyan + bold + "╔══════════════════════════════════════════════════════╗")
	fmt.Println("║         🚗  RIDE SERVICE — gRPC Demo Client           ║")
	fmt.Println("║                                                        ║")
	fmt.Println("║  Este cliente demostrará los 4 patrones de gRPC:       ║")
	fmt.Println("║   1. Unary RPC          — RequestRide                  ║")
	fmt.Println("║   2. Server Streaming   — TrackRide                    ║")
	fmt.Println("║   3. Client Streaming   — RecordRoute                  ║")
	fmt.Println("║   4. Bidi Streaming     — RideChat                     ║")
	fmt.Println("╚══════════════════════════════════════════════════════╝" + reset)
	fmt.Println()

	// Conectar al servidor (sin TLS para simplificidad del demo)
	// grpc.NewClient conecta de forma lazy; la conexión física ocurre en la primera llamada.
	addr := "localhost:50051"
	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatalf(red+"No se pudo conectar a %s: %v"+reset, addr, err)
	}
	defer conn.Close()

	fmt.Printf(green+"  ✓ Conectado al servidor en %s\n"+reset, addr)

	client := pb.NewRideServiceClient(conn)

	// ── Demo 1: UNARY ──────────────────────────────────────────
	rideID := demoUnary(client)
	pause("Continuar al Demo 2")

	// ── Demo 2: SERVER STREAMING ───────────────────────────────
	demoServerStream(client, rideID)
	pause("Continuar al Demo 3")

	// ── Demo 3: CLIENT STREAMING ───────────────────────────────
	demoClientStream(client)
	pause("Continuar al Demo 4")

	// ── Demo 4: BIDI STREAMING ─────────────────────────────────
	demoBidiStream(client)

	// Fin del demo
	fmt.Println()
	fmt.Println(green + bold + "╔══════════════════════════════════════════════════════╗")
	fmt.Println("║          ✅  DEMO COMPLETO — 4/4 patrones              ║")
	fmt.Println("║                                                        ║")
	fmt.Println("║   Unary          ✓   Server Streaming  ✓              ║")
	fmt.Println("║   Client Stream  ✓   Bidi Streaming    ✓              ║")
	fmt.Println("╚══════════════════════════════════════════════════════╝" + reset)
	fmt.Println()
}
