// =============================================================
//  server/main.go  –  Implementación del RideService en gRPC
//
//  Demuestra los 4 patrones de comunicación de gRPC:
//    1. Unary           → RequestRide
//    2. Server Streaming→ TrackRide
//    3. Client Streaming→ RecordRoute
//    4. Bidi Streaming  → RideChat
// =============================================================

package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net"
	"time"

	pb "grpc-demo/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ─── Paleta de colores ANSI para logs llamativos en consola ──────────────────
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

// Helpers de logging con prefijo y color -─────────────────────────────────────
func logInfo(format string, a ...any) {
	fmt.Printf(cyan+"[SERVER]"+reset+" "+format+"\n", a...)
}

func logOK(format string, a ...any) {
	fmt.Printf(green+bold+"[SERVER] ✓  "+reset+format+"\n", a...)
}

func logPush(label, format string, a ...any) {
	prefix := fmt.Sprintf(magenta+"[SERVER] ▶  [%s] "+reset, label)
	fmt.Printf(prefix+format+"\n", a...)
}

func logRecv(label, format string, a ...any) {
	prefix := fmt.Sprintf(yellow+"[SERVER] ◀  [%s] "+reset, label)
	fmt.Printf(prefix+format+"\n", a...)
}

func logSection(title string) {
	bar := "═══════════════════════════════════════════"
	fmt.Printf("\n"+cyan+bold+"╔%s╗\n║  %-41s║\n╚%s╝"+reset+"\n\n", bar, title, bar)
}

// ─── Estructura que implementa el server ─────────────────────────────────────
// Embeber UnimplementedRideServiceServer garantiza compatibilidad hacia adelante.
type rideServer struct {
	pb.UnimplementedRideServiceServer
}

// =============================================================
//  PATRÓN 1 – UNARY RPC
//  RequestRide: cliente envía origen/destino → servidor confirma viaje
// =============================================================
func (s *rideServer) RequestRide(ctx context.Context, req *pb.RideRequest) (*pb.RideResponse, error) {
	logSection("UNARY — RequestRide")
	logInfo("Solicitud de: "+bold+"%s"+reset, req.PassengerName)
	logInfo("  Origen  → lat: %.4f  lng: %.4f", req.Origin.Latitude, req.Origin.Longitude)
	logInfo("  Destino → lat: %.4f  lng: %.4f", req.Destination.Latitude, req.Destination.Longitude)

	// Validación básica con error gRPC tipado
	if req.Origin == nil || req.Destination == nil {
		return nil, status.Error(codes.InvalidArgument, "origen y destino son obligatorios")
	}
	if req.PassengerName == "" {
		return nil, status.Error(codes.InvalidArgument, "nombre del pasajero requerido")
	}

	// Simular asignación de conductor
	type driver struct{ name, vehicle string }
	fleet := []driver{
		{"Carlos Mamani", "Toyota Corolla · ABC-123"},
		{"Ana Flores", "Honda Civic · XYZ-456"},
		{"Luis Quispe", "Hyundai Elantra · DEF-789"},
	}
	d := fleet[rand.Intn(len(fleet))]
	rideID := fmt.Sprintf("RIDE-%04d", rand.Intn(9000)+1000)
	eta := int32(rand.Intn(7) + 2)

	resp := &pb.RideResponse{
		RideId:           rideID,
		DriverName:       d.name,
		Vehicle:          d.vehicle,
		EstimatedMinutes: eta,
		Status:           "CONFIRMED",
	}

	logOK("Viaje confirmado  ID="+bold+"%s"+reset+"  conductor=%s  ETA=%d min", rideID, d.name, eta)
	return resp, nil
}

// =============================================================
//  PATRÓN 2 – SERVER STREAMING RPC
//  TrackRide: cliente envía rideID → servidor emite flujo de GPS
// =============================================================
func (s *rideServer) TrackRide(req *pb.TrackRequest, stream pb.RideService_TrackRideServer) error {
	logSection("SERVER STREAMING — TrackRide")
	logInfo("Tracking solicitado para viaje "+bold+"%s"+reset, req.RideId)

	// Ruta simulada sobre La Paz, Bolivia
	route := []struct {
		lat, lng float64
		desc     string
	}{
		{-16.4990, -68.1510, "Conductor en camino… asignado"},
		{-16.5000, -68.1498, "A 4 cuadras del pasajero"},
		{-16.5010, -68.1487, "A 3 cuadras del pasajero"},
		{-16.5020, -68.1476, "A 2 cuadras del pasajero"},
		{-16.5030, -68.1465, "A 1 cuadra — casi llega!"},
		{-16.5040, -68.1454, "Conductor llegó al punto de recogida"},
		{-16.5060, -68.1435, "Viaje iniciado 🚗"},
		{-16.5085, -68.1410, "En ruta — 40% completado"},
		{-16.5110, -68.1383, "En ruta — 70% completado"},
		{-16.5135, -68.1355, "Llegando al destino… 95%"},
	}

	for i, pt := range route {
		// Respetar cancelación del contexto (cliente desconectado)
		if err := stream.Context().Err(); err != nil {
			logInfo("Cliente desconectado, cancelando stream")
			return status.Error(codes.Canceled, "cliente desconectado")
		}

		update := &pb.GPSUpdate{
			RideId:          req.RideId,
			Position:        &pb.Coordinate{Latitude: pt.lat, Longitude: pt.lng},
			SpeedKmh:        float64(rand.Intn(25) + 20),
			Status:          pt.desc,
			Timestamp:       time.Now().Format("15:04:05"),
			ProgressPercent: int32((i + 1) * 10),
		}

		if err := stream.Send(update); err != nil {
			return err
		}
		logPush("GPS", "#%02d → (%7.4f, %7.4f)  %3.0f km/h  %3d%%  %s",
			i+1, pt.lat, pt.lng, update.SpeedKmh, update.ProgressPercent, pt.desc)

		time.Sleep(1 * time.Second) // 1 actualización por segundo
	}

	logOK("Stream GPS finalizado para %s", req.RideId)
	return nil
}

// =============================================================
//  PATRÓN 3 – CLIENT STREAMING RPC
//  RecordRoute: cliente envía flujo de coordenadas → servidor calcula km
// =============================================================

// haversine calcula la distancia en km entre dos puntos GPS
func haversine(lat1, lon1, lat2, lon2 float64) float64 {
	const R = 6371.0
	φ1 := lat1 * math.Pi / 180
	φ2 := lat2 * math.Pi / 180
	Δφ := (lat2 - lat1) * math.Pi / 180
	Δλ := (lon2 - lon1) * math.Pi / 180
	a := math.Sin(Δφ/2)*math.Sin(Δφ/2) +
		math.Cos(φ1)*math.Cos(φ2)*math.Sin(Δλ/2)*math.Sin(Δλ/2)
	return R * 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
}

func (s *rideServer) RecordRoute(stream pb.RideService_RecordRouteServer) error {
	logSection("CLIENT STREAMING — RecordRoute")
	logInfo("Esperando flujo de puntos de ruta del conductor…")

	var (
		points  []*pb.RoutePoint
		totalKm float64
		start   = time.Now()
	)

	for {
		pt, err := stream.Recv()
		if err == io.EOF {
			// El cliente cerró su stream: respondemos con el resumen
			break
		}
		if err != nil {
			return status.Errorf(codes.Internal, "error recibiendo punto: %v", err)
		}

		points = append(points, pt)
		n := len(points)

		// Sumar distancia incremental entre el punto anterior y el actual
		if n > 1 {
			prev := points[n-2]
			totalKm += haversine(
				prev.Position.Latitude, prev.Position.Longitude,
				pt.Position.Latitude, pt.Position.Longitude,
			)
		}
		logRecv("RUTA", "Punto #%02d → (%.4f, %.4f)  total acum: %.3f km  @ %s",
			n, pt.Position.Latitude, pt.Position.Longitude, totalKm, pt.Timestamp)
	}

	elapsed := time.Since(start)
	avgSpeed := 0.0
	if h := elapsed.Hours(); h > 0 {
		avgSpeed = totalKm / h
	}

	summary := &pb.RouteSummary{
		TotalKm:     totalKm,
		TotalPoints: int32(len(points)),
		Duration:    elapsed.Round(time.Second).String(),
		AvgSpeedKmh: avgSpeed,
	}

	logOK("Ruta registrada → %.3f km  |  %d puntos  |  %.0f km/h promedio",
		totalKm, len(points), avgSpeed)
	return stream.SendAndClose(summary)
}

// =============================================================
//  PATRÓN 4 – BIDIRECTIONAL STREAMING RPC
//  RideChat: pasajero y conductor se envían mensajes simultáneamente
// =============================================================
func (s *rideServer) RideChat(stream pb.RideService_RideChatServer) error {
	logSection("BIDI STREAMING — RideChat")
	logInfo("Chat activo — esperando mensajes del pasajero…")

	// Respuestas predefinidas que el "conductor" (servidor) enviará
	driverLines := []string{
		"¡Hola! Soy tu conductor, ya voy en camino.",
		"Entendido, tomo la ruta por la Avenida Arce.",
		"Veo que hay tráfico, busco alternativa.",
		"Llegando en 2 minutos, estoy en la esquina.",
		"Ya llegué, estoy en el auto azul frente al edificio.",
	}
	idx := 0

	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			logOK("Pasajero cerró el chat")
			return nil
		}
		if err != nil {
			return status.Errorf(codes.Internal, "error en chat: %v", err)
		}

		logRecv("CHAT", bold+"%s"+reset+": %s", msg.Sender, msg.Message)

		// El servidor (conductor) responde con la siguiente línea
		if idx < len(driverLines) {
			time.Sleep(400 * time.Millisecond) // simular tiempo de escritura
			reply := &pb.ChatMessage{
				Sender:    "Conductor",
				Message:   driverLines[idx],
				Timestamp: time.Now().Format("15:04:05"),
			}
			if err := stream.Send(reply); err != nil {
				return err
			}
			logPush("CHAT", bold+"Conductor"+reset+": %s", reply.Message)
			idx++
		}
	}
}

// =============================================================
//  MAIN – arrancar el servidor gRPC
// =============================================================
func main() {
	port := ":50051"
	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Error al escuchar en %s: %v", port, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterRideServiceServer(grpcServer, &rideServer{})

	fmt.Println()
	fmt.Println(cyan + bold + "╔══════════════════════════════════════════════╗")
	fmt.Println("║          🚗  RIDE SERVICE — gRPC Demo          ║")
	fmt.Println("║                                                ║")
	fmt.Println("║  Patrones:                                     ║")
	fmt.Println("║    1. Unary           → RequestRide            ║")
	fmt.Println("║    2. Server Streaming→ TrackRide              ║")
	fmt.Println("║    3. Client Streaming→ RecordRoute            ║")
	fmt.Println("║    4. Bidi Streaming  → RideChat               ║")
	fmt.Println("║                                                ║")
	fmt.Printf("║  Escuchando en puerto %-24s║\n", port+" ...")
	fmt.Println("╚══════════════════════════════════════════════╝" + reset)
	fmt.Println()

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Error al servir: %v", err)
	}
}
