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

// Visual helper functions

func header(num int, title, subtitle string) {
	bar := "══════════════════════════════════════════════════════"
	fmt.Printf("\n"+blue+bold+
		"╔%s╗\n"+
		"║ DEMO %d/4 %-44s║\n"+
		"║  %-52s║\n"+
		"╚%s╝"+reset+"\n\n",
		bar, num, title, subtitle, bar)
}

func logSend(format string, a ...any) {
	fmt.Printf(cyan+"  [CLIENT] "+reset+format+"\n", a...)
}

func logRecv(format string, a ...any) {
	fmt.Printf(green+"  [SERVER] "+reset+format+"\n", a...)
}

func logChat(sender, msg string) {
	var color string
	if sender == "Passenger" {
		color = yellow
	} else {
		color = magenta
	}
	fmt.Printf("  "+color+bold+"[%s]"+reset+" %s\n", sender, msg)
}

func pause(prompt string) {
	fmt.Printf("\n"+yellow+bold+"  %s"+reset+"  [Press Enter]\n", prompt)
	stdin.ReadString('\n')
}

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

func separator() {
	fmt.Println(white + "  ────────────────────────────────────────────────────" + reset)
}

// Demo 1
func demoUnary(client pb.RideServiceClient) string {
	header(1, "UNARY RPC", "RequestRide - single request and single response")

	fmt.Println(white + "Concept:" + reset)
	fmt.Println("The client sends one request and receives exactly one response.")
	fmt.Println("This pattern is similar to a traditional HTTP request.")

	pause("Start RequestRide demonstration")

	req := &pb.RideRequest{
		PassengerName: "Alex Student",
		Origin:        &pb.Coordinate{Latitude: -16.5000, Longitude: -68.1500},
		Destination:   &pb.Coordinate{Latitude: -16.5200, Longitude: -68.1300},
	}

	logSend("RequestRide(passenger=%q)", req.PassengerName)
	logSend("Origin:      lat=%.4f  lng=%.4f", req.Origin.Latitude, req.Origin.Longitude)
	logSend("Destination: lat=%.4f  lng=%.4f", req.Destination.Latitude, req.Destination.Longitude)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.RequestRide(ctx, req)
	if err != nil {
		log.Fatalf(red+"RequestRide failed: %v"+reset, err)
	}

	separator()

	logRecv(bold + "Ride confirmed" + reset)
	logRecv("Ride ID  : %s", resp.RideId)
	logRecv("Driver   : %s", resp.DriverName)
	logRecv("Vehicle  : %s", resp.Vehicle)
	logRecv("ETA      : %d minutes", resp.EstimatedMinutes)
	logRecv("Status   : %s", resp.Status)

	fmt.Printf("\n"+green+bold+"Unary RPC completed. Ride %s created.\n"+reset, resp.RideId)

	return resp.RideId
}

// Demo 2
func demoServerStream(client pb.RideServiceClient, rideID string) {
	header(2, "SERVER STREAMING", "TrackRide - one request and multiple responses")

	fmt.Println(white + "Concept:" + reset)
	fmt.Println("The client sends one request and the server responds")
	fmt.Println("with a continuous stream of messages.")

	pause("Start TrackRide demonstration")

	logSend("TrackRide(ride_id=%q)", rideID)
	fmt.Println()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := client.TrackRide(ctx, &pb.TrackRequest{RideId: rideID})
	if err != nil {
		log.Fatalf(red+"TrackRide stream error: %v"+reset, err)
	}

	for {
		update, err := stream.Recv()

		if err == io.EOF {
			break
		}

		if err != nil {
			log.Fatalf(red+"Error receiving update: %v"+reset, err)
		}

		bar := buildProgressBar(int(update.ProgressPercent), 20)

		logRecv("[%s] %s  %.0f km/h  %s",
			update.Timestamp,
			bar,
			update.SpeedKmh,
			update.Status,
		)
	}

	fmt.Println("\n" + green + bold + "Server streaming completed. Tracking finished." + reset)
}

// Demo 3
func demoClientStream(client pb.RideServiceClient) {
	header(3, "CLIENT STREAMING", "RecordRoute - multiple requests and one response")

	fmt.Println(white + "Concept:" + reset)
	fmt.Println("The client sends multiple messages to the server.")
	fmt.Println("The server responds only once when the stream finishes.")

	pause("Start RecordRoute demonstration")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := client.RecordRoute(ctx)
	if err != nil {
		log.Fatalf(red+"Error opening RecordRoute stream: %v"+reset, err)
	}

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

	logSend("Sending %d route points to server", len(waypoints))
	fmt.Println()

	for i, wp := range waypoints {

		pt := &pb.RoutePoint{
			Position:  &pb.Coordinate{Latitude: wp.lat, Longitude: wp.lng},
			Timestamp: time.Now().Format("15:04:05"),
		}

		if err := stream.Send(pt); err != nil {
			log.Fatalf(red+"Error sending point: %v"+reset, err)
		}

		logSend("Point %02d sent (%.4f, %.4f)", i+1, wp.lat, wp.lng)

		time.Sleep(600 * time.Millisecond)
	}

	summary, err := stream.CloseAndRecv()
	if err != nil {
		log.Fatalf(red+"Error receiving summary: %v"+reset, err)
	}

	separator()

	logRecv(bold + "Route summary:" + reset)
	logRecv("Total distance : %.3f km", summary.TotalKm)
	logRecv("Points sent    : %d", summary.TotalPoints)
	logRecv("Duration       : %s", summary.Duration)
	logRecv("Average speed  : %.0f km/h", summary.AvgSpeedKmh)

	fmt.Println("\n" + green + bold + "Client streaming completed. Route recorded." + reset)
}

// Demo 4
func demoBidiStream(client pb.RideServiceClient) {
	header(4, "BIDIRECTIONAL STREAMING", "RideChat - simultaneous two-way streaming")

	fmt.Println(white + "Concept:" + reset)
	fmt.Println("Both client and server send messages simultaneously.")
	fmt.Println("Each side can send and receive independently.")

	pause("Start RideChat demonstration")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := client.RideChat(ctx)
	if err != nil {
		log.Fatalf(red+"Error opening RideChat stream: %v"+reset, err)
	}

	passengerLines := []string{
		"Hello. I am waiting near the green building.",
		"Could you take the main avenue? Traffic is lighter.",
		"There is a small detour ahead.",
		"I see the car. I have a blue backpack.",
		"Thank you for the ride.",
	}

	var wg sync.WaitGroup
	wg.Add(2)

	// Send user messages
	go func() {
		defer wg.Done()

		for _, line := range passengerLines {

			msg := &pb.ChatMessage{
				Sender:    "Passenger",
				Message:   line,
				Timestamp: time.Now().Format("15:04:05"),
			}

			if err := stream.Send(msg); err != nil {
				return
			}

			logChat("Passenger", line)

			time.Sleep(1200 * time.Millisecond)
		}

		stream.CloseSend()
	}()

	// Receive rider responses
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

			logChat("Driver", msg.Message)
		}
	}()

	wg.Wait()

	fmt.Println("\n" + green + bold + "Bidirectional streaming completed. Chat finished." + reset)
}

func main() {
	fmt.Println()
	fmt.Println(cyan + bold + "╔══════════════════════════════════════════════════════╗")
	fmt.Println("║           RIDE SERVICE - gRPC Demo Client            ║")
	fmt.Println("║                                                      ║")
	fmt.Println("║  This client demonstrates the four gRPC patterns:    ║")
	fmt.Println("║  1. Unary RPC                                        ║")
	fmt.Println("║  2. Server Streaming                                 ║")
	fmt.Println("║  3. Client Streaming                                 ║")
	fmt.Println("║  4. Bidirectional Streaming                          ║")
	fmt.Println("╚══════════════════════════════════════════════════════╝" + reset)
	fmt.Println()

	addr := "localhost:50051"

	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)https://github.com/Jamh4949/gRPC-example/pull/1/conflict?name=proto%252Fride.proto&base_oid=00a55fdbfa3b8c4d6b306bbaa36077913b22c01a&head_oid=a4148d04b12f0a751ace2035390656cac087a4c8
	if err != nil {
		log.Fatalf(red+"Could not connect to %s: %v"+reset, addr, err)
	}

	defer conn.Close()

	fmt.Printf(green+"Connected to server at %s\n"+reset, addr)

	client := pb.NewRideServiceClient(conn)

	rideID := demoUnary(client)
	pause("Continue to Demo 2")

	demoServerStream(client, rideID)
	pause("Continue to Demo 3")

	demoClientStream(client)
	pause("Continue to Demo 4")

	demoBidiStream(client)

	fmt.Println()
	fmt.Println(green + bold + "╔══════════════════════════════════════════════════════╗")
	fmt.Println("║                DEMONSTRATION COMPLETE                ║")
	fmt.Println("║                                                      ║")
	fmt.Println("║  Unary RPC              Completed                    ║")
	fmt.Println("║  Server Streaming       Completed                    ║")
	fmt.Println("║  Client Streaming       Completed                    ║")
	fmt.Println("║  Bidirectional Stream   Completed                    ║")
	fmt.Println("╚══════════════════════════════════════════════════════╝" + reset)
	fmt.Println()
}
