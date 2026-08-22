package transport

import (
	"context"
	"errors"
	"log"
	"net"
	"sync"
)

const BUFFER_SIZE = 2048       // 2KB
const CHANNEL_CAPACITY = 10000 // 10.000
type Packet struct {
	Addr       *net.UDPAddr
	Data       []byte
	DataBuffer *DataBuffer
}

type DataBuffer struct {
	Buffer []byte
}

type UDPTransportInterface interface{
	Conn() *net.UDPConn
	ListenAddr() string
	IncomingPackets() chan Packet

	Start(ctx context.Context) error
	Stop() error
}

type UDPTransport struct {
	conn            *net.UDPConn
	listenAddr      string
	incomingPackets chan Packet
}

type UDPTransportWithoutBufferPool struct {
	conn            *net.UDPConn
	listenAddr      string
	incomingPackets chan Packet
}

var BufferPool = sync.Pool{
	New: func() interface{} {
		return &DataBuffer{
			Buffer: make([]byte, BUFFER_SIZE),
		}
	},
}

func NewUDPTransport(address string, withPool bool) UDPTransportInterface {
	incomingPacketsChan := make(chan Packet, CHANNEL_CAPACITY)
	if withPool {
		return &UDPTransport{
			listenAddr:      address,
			incomingPackets: incomingPacketsChan,
		}
	}
	return &UDPTransportWithoutBufferPool{
		listenAddr: 		address,
		incomingPackets: 	incomingPacketsChan,
	}
}

func (t *UDPTransport) Conn() *net.UDPConn {
	return t.conn
}
func (t *UDPTransport) ListenAddr() string {
	return t.listenAddr
}
func (t *UDPTransport) IncomingPackets() chan Packet {
	return t.incomingPackets
}

func (t *UDPTransport) Start(ctx context.Context) error {
	srv, err := net.ResolveUDPAddr("udp", t.listenAddr)
	if err != nil {
		return err
	}

	conn, err := net.ListenUDP("udp", srv)
	if err != nil {
		return err
	}

	t.conn = conn

	go func() {
		<-ctx.Done()
		log.Println("Shutting down udp server")
		t.Stop()
	}()

	go func() {
		defer close(t.incomingPackets)

		for {
			buffPtr := BufferPool.Get().(*DataBuffer)
			buff := buffPtr.Buffer

			n, addr, err := t.conn.ReadFromUDP(buff)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					log.Println("UDP connection closed gracefully.")
					return
				}

				log.Printf("Read data failed: %s\n", err.Error())
				continue
			}

			packet := Packet{
				Addr:       addr,
				Data:       buff[:n],
				DataBuffer: buffPtr,
			}
			select {
			case <-ctx.Done():
				BufferPool.Put(buffPtr)
				return
			case t.incomingPackets <- packet:

			default:
				BufferPool.Put(buffPtr)
				log.Println("IncomingPackets channel is full, dropping packet")
			}
		}
	}()

	return nil
}

func (t *UDPTransport) Stop() error {
	if t.conn != nil {
		return t.conn.Close()
	}

	return nil
}

func (t *UDPTransportWithoutBufferPool) Conn() *net.UDPConn {
	return t.conn
}
func (t *UDPTransportWithoutBufferPool) ListenAddr() string {
	return t.listenAddr
}
func (t *UDPTransportWithoutBufferPool) IncomingPackets() chan Packet {
	return t.incomingPackets
}

func (t *UDPTransportWithoutBufferPool) Start(ctx context.Context) error {
	srv, err := net.ResolveUDPAddr("udp", t.listenAddr)
	if err != nil {
		return err
	}

	conn, err := net.ListenUDP("udp", srv)
	if err != nil {
		return err
	}

	t.conn = conn

	go func() {
		<-ctx.Done()
		log.Println("Shutting down udp server")
		t.Stop()
	}()

	go func() {
		defer close(t.incomingPackets)

		for {
			buff := make([]byte, BUFFER_SIZE)

			n, addr, err := t.conn.ReadFromUDP(buff)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					log.Println("UDP connection closed gracefully.")
					return
				}

				log.Printf("Read data failed: %s\n", err.Error())
				continue
			}

			packet := Packet{
				Addr:       addr,
				Data:       buff[:n],
			}
			select {
			case <-ctx.Done():
				return
			case t.incomingPackets <- packet:

			default:
				log.Println("IncomingPackets channel is full, dropping packet")
			}
		}
	}()

	return nil
}

func (t *UDPTransportWithoutBufferPool) Stop() error {
	if t.conn != nil {
		return t.conn.Close()
	}

	return nil
}
