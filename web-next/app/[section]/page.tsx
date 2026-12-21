import Operations from "@/components/operations";
import {notFound} from "next/navigation";
const sections=["live","replay","aircraft","alerts","weather","analytics","ai","lakehouse","governance","health"];
export default async function Page({params}:{params:Promise<{section:string}>}) {
 const {section}=await params; if(!sections.includes(section)) notFound(); return <Operations section={section}/>;
}
