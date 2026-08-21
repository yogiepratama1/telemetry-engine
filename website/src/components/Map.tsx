import { useEffect, useState } from 'react';
import { MapContainer, TileLayer, Marker, Popup } from 'react-leaflet';
import L from 'leaflet';
import 'leaflet/dist/leaflet.css';

const truckIcon = L.divIcon({
  html: '<div style="font-size: 24px; text-shadow: 0 0 5px rgba(0,0,0,0.5);">🚛</div>',
  className: 'custom-truck-icon',
  iconSize: [30, 30],
  iconAnchor: [15, 15],
});

interface TruckState {
  device_id: string;
  timestamp: number;
  lat: number;
  long: number;
  speed: number;
  engine_temp: number;
}

export default function FleetMap() {
  const [trucks, setTrucks] = useState<TruckState[]>([]);

  useEffect(() => {
    // Connect to the Server-Sent Events (SSE) stream
    const eventSource = new EventSource('/api/fleet-stream');

    eventSource.onmessage = (event) => {
      try {
        const data: TruckState[] = JSON.parse(event.data);
        console.log("SSE Update Received. First truck lat:", data[0]?.lat, "long:", data[0]?.long);
        setTrucks(data);
      } catch (err) {
        console.error("Error parsing SSE data:", err);
      }
    };

    eventSource.onerror = (error) => {
      console.error("SSE connection error:", error);
      // EventSource automatically attempts to reconnect on drop.
    };

    // Cleanup: close the SSE connection when the component unmounts
    return () => {
      eventSource.close();
    };
  }, []);

  // Default center point (e.g., Jakarta)
  const defaultCenter: [number, number] = [-6.200000, 106.816666];

  return (
    <div style={{ height: '100%', width: '100%', borderRadius: '12px', overflow: 'hidden' }}>
      <MapContainer center={defaultCenter} zoom={14} style={{ height: '100%', width: '100%' }}>
        <TileLayer
          attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors'
          url="https://{s}.basemaps.cartocdn.com/rastertiles/voyager/{z}/{x}/{y}{r}.png"
        />
        
        {trucks.map((truck) => (
          <Marker key={`${truck.device_id}-${truck.timestamp}`} position={[truck.lat, truck.long]} icon={truckIcon}>
            <Popup>
              <div className="popup-content">
                <strong>{truck.device_id}</strong><br/>
                Speed: {truck.speed} km/h<br/>
                Engine: {truck.engine_temp} °C<br/>
                Last Seen: {new Date(truck.timestamp).toLocaleTimeString()}
              </div>
            </Popup>
          </Marker>
        ))}
      </MapContainer>
    </div>
  );
}
