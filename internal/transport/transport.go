package transport

import (
	"context"
	"errors"
	"log"
	"net"
	"sync"
)

const BUFFER_SIZE = 2048 // 2KB
const CHANNEL_CAPACITY = 10000 // 10.000
type Packet struct {
	Addr *net.UDPAddr
	Data []byte
	DataBuffer *DataBuffer
}

type DataBuffer struct {
	Buffer []byte
}

type UDPTransport struct {
	conn *net.UDPConn
	listenAddr string
	IncomingPackets chan Packet
}

var BufferPool = sync.Pool{
	New: func() interface{} {
		return &DataBuffer{
			Buffer: make([]byte, BUFFER_SIZE),
		}
	},
}

func NewUDPTransport(address string)*UDPTransport {
	return &UDPTransport{
		listenAddr: address,
		IncomingPackets: make(chan Packet, CHANNEL_CAPACITY),
	}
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
		defer close(t.IncomingPackets)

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
					Addr: addr,
					Data: buff[:n],
					DataBuffer: buffPtr,
			}
			select {
			case <-ctx.Done():
				BufferPool.Put(buffPtr)
				return
			case t.IncomingPackets <- packet:
				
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