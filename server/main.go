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

// Visual helpers

func logInfo(format string, a ...any) {
	fmt.Printf(cyan+"[SERVER] "+reset+format+"\n", a...)
}

func logOK(format string, a ...any) {
	fmt.Printf(green+bold+"[SERVER] "+reset+format+"\n", a...)
}

func logSend(label, format string, a ...any) {
	prefix := fmt.Sprintf(magenta+"[SERVER] [%s] "+reset, label)
	fmt.Printf(prefix+format+"\n", a...)
}

func logRecv(label, format string, a ...any) {
	prefix := fmt.Sprintf(yellow+"[SERVER] [%s] "+reset, label)
	fmt.Printf(prefix+format+"\n", a...)
}

func logSection(title string) {
	bar := "═══════════════════════════════════════════"
	fmt.Printf("\n"+cyan+bold+"╔%s╗\n║  %-41s║\n╚%s╝"+reset+"\n\n", bar, title, bar)
}

type rideServer struct {
	pb.UnimplementedRideServiceServer
}

// Demo 1
func (s *rideServer) RequestRide(ctx context.Context, req *pb.RideRequest) (*pb.RideResponse, error) {
	logSection("UNARY RPC - RequestRide")

	logInfo("Passenger: %s", req.PassengerName)
	logInfo("Origin:      lat=%.4f  lng=%.4f", req.Origin.Latitude, req.Origin.Longitude)
	logInfo("Destination: lat=%.4f  lng=%.4f", req.Destination.Latitude, req.Destination.Longitude)

	if req.Origin == nil || req.Destination == nil {
		return nil, status.Error(codes.InvalidArgument, "origin and destination are required")
	}

	if req.PassengerName == "" {
		return nil, status.Error(codes.InvalidArgument, "passenger name is required")
	}

	type driver struct{ name, vehicle string }

	fleet := []driver{
		{"Carlos Mamani", "Toyota Corolla - ABC-123"},
		{"Ana Flores", "Honda Civic - XYZ-456"},
		{"Luis Quispe", "Hyundai Elantra - DEF-789"},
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

	logOK("Ride confirmed. ID=%s Driver=%s ETA=%d minutes", rideID, d.name, eta)

	return resp, nil
}

// Demo 2
func (s *rideServer) TrackRide(req *pb.TrackRequest, stream pb.RideService_TrackRideServer) error {
	logSection("SERVER STREAMING - TrackRide")
	logInfo("Tracking request for ride %s", req.RideId)

	route := []struct {
		lat, lng float64
		desc     string
	}{
		{-16.4990, -68.1510, "Driver assigned and heading to passenger"},
		{-16.5000, -68.1498, "Four blocks away"},
		{-16.5010, -68.1487, "Three blocks away"},
		{-16.5020, -68.1476, "Two blocks away"},
		{-16.5030, -68.1465, "One block away"},
		{-16.5040, -68.1454, "Driver arrived at pickup location"},
		{-16.5060, -68.1435, "Ride started"},
		{-16.5085, -68.1410, "Trip in progress 40 percent"},
		{-16.5110, -68.1383, "Trip in progress 70 percent"},
		{-16.5135, -68.1355, "Approaching destination"},
	}

	for i, pt := range route {

		if err := stream.Context().Err(); err != nil {
			logInfo("Client disconnected, cancelling stream")
			return status.Error(codes.Canceled, "client disconnected")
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

		logSend("GPS",
			"Point %02d (%.4f, %.4f) Speed %.0f km/h Progress %d%% Status %s",
			i+1, pt.lat, pt.lng, update.SpeedKmh, update.ProgressPercent, pt.desc)

		time.Sleep(time.Second)
	}

	logOK("GPS stream finished for ride %s", req.RideId)

	return nil
}

// Demo 3
func (s *rideServer) RecordRoute(stream pb.RideService_RecordRouteServer) error {
	logSection("CLIENT STREAMING - RecordRoute")
	logInfo("Waiting for route points from client")

	var (
		points  []*pb.RoutePoint
		totalKm float64
		start   = time.Now()
	)

	for {

		pt, err := stream.Recv()

		if err == io.EOF {
			break
		}

		if err != nil {
			return status.Errorf(codes.Internal, "error receiving point: %v", err)
		}

		points = append(points, pt)
		n := len(points)

		if n > 1 {

			prev := points[n-2]

			totalKm += haversine(
				prev.Position.Latitude,
				prev.Position.Longitude,
				pt.Position.Latitude,
				pt.Position.Longitude,
			)
		}

		logRecv("ROUTE",
			"Point %02d (%.4f, %.4f) Total %.3f km Time %s",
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

	logOK("Route recorded %.3f km | %d points | %.0f km/h average",
		totalKm, len(points), avgSpeed)

	return stream.SendAndClose(summary)
}

func haversine(lat1, lon1, lat2, lon2 float64) float64 {
	const earthRadiusKm = 6371.0

	lat1Rad := lat1 * math.Pi / 180
	lat2Rad := lat2 * math.Pi / 180

	deltaLat := (lat2 - lat1) * math.Pi / 180
	deltaLon := (lon2 - lon1) * math.Pi / 180

	a := math.Sin(deltaLat/2)*math.Sin(deltaLat/2) +
		math.Cos(lat1Rad)*math.Cos(lat2Rad)*
			math.Sin(deltaLon/2)*math.Sin(deltaLon/2)

	return earthRadiusKm * 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
}

// Demo 4
func (s *rideServer) RideChat(stream pb.RideService_RideChatServer) error {
	logSection("BIDIRECTIONAL STREAMING - RideChat")
	logInfo("Chat session started")

	driverLines := []string{
		"Hello. I am your driver and I am on the way.",
		"Understood. I will take the main avenue.",
		"I see traffic ahead. Looking for an alternative route.",
		"Arriving in two minutes.",
		"I have arrived. Waiting in front of the building.",
	}

	idx := 0

	for {

		msg, err := stream.Recv()

		if err == io.EOF {
			logOK("Passenger closed the chat")
			return nil
		}

		if err != nil {
			return status.Errorf(codes.Internal, "chat error: %v", err)
		}

		logRecv("CHAT", "%s: %s", msg.Sender, msg.Message)

		if idx < len(driverLines) {

			time.Sleep(400 * time.Millisecond)

			reply := &pb.ChatMessage{
				Sender:    "Driver",
				Message:   driverLines[idx],
				Timestamp: time.Now().Format("15:04:05"),
			}

			if err := stream.Send(reply); err != nil {
				return err
			}

			logSend("CHAT", "Driver: %s", reply.Message)

			idx++
		}
	}
}

func main() {
	port := ":50051"

	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Failed to listen on %s: %v", port, err)
	}

	grpcServer := grpc.NewServer()

	pb.RegisterRideServiceServer(grpcServer, &rideServer{})

	fmt.Println()
	fmt.Println(cyan + bold + "╔══════════════════════════════════════════════╗")
	fmt.Println("║           RIDE SERVICE - gRPC Server         ║")
	fmt.Println("║                                              ║")
	fmt.Println("║  RPC Patterns                                ║")
	fmt.Println("║    1. Unary RPC          RequestRide         ║")
	fmt.Println("║    2. Server Streaming   TrackRide           ║")
	fmt.Println("║    3. Client Streaming   RecordRoute         ║")
	fmt.Println("║    4. Bidirectional      RideChat            ║")
	fmt.Println("║                                              ║")
	fmt.Printf("║  Listening on %-30s ║\n", port)
	fmt.Println("╚══════════════════════════════════════════════╝" + reset)
	fmt.Println()

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
