import type {Metadata} from "next";
import "leaflet/dist/leaflet.css";
import "./globals.css";
export const metadata: Metadata={title:"AeroWatch | Operations Center",description:"Supervision aéronautique et intelligence décisionnelle"};
export default function RootLayout({children}:{children:React.ReactNode}) {
  return <html lang="fr"><body>{children}</body></html>;
}
