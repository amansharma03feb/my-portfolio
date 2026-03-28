import { useState, useEffect, useRef } from "react";

const BG="#020d1a",S1="#041525",S2="#07192e",CARD="#0a1e38",BD="#12305a",DIM="#0c2240";
const CY="#22d3ee",AM="#f59e0b",GN="#34d399",PU="#a78bfa",BL="#60a5fa",RD="#f87171";
const TXT="#cfe4f8",SUB="#2e5a80",GHOST="#1e4060";
const MONO=`ui-monospace,'Cascadia Code',SFMono,'Fira Mono','Courier New',monospace`;
const DISP=`system-ui,-apple-system,'Segoe UI',Helvetica,Arial,sans-serif`;

/* ─── Global styles — rendered directly in JSX, not via useEffect ─────────── */
const GLOBAL_CSS = `
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  html { scroll-behavior: smooth; }
  body { overflow-x: hidden; background: ${BG}; }
  ::-webkit-scrollbar { width: 3px; height: 3px; }
  ::-webkit-scrollbar-thumb { background: ${BD}; border-radius: 2px; }
  @keyframes ping  { 0%   { transform:scale(1);opacity:.5 } 100% { transform:scale(3);opacity:0 } }
  @keyframes blink { 0%,100% { opacity:1 } 50% { opacity:0 } }

  /* Two-column grids — collapse to 1 col below 720px */
  .g2   { display:grid; gap:20px; grid-template-columns:1fr; align-items:start; }
  .g2eq { display:grid; gap:36px; grid-template-columns:1fr; }
  @media(min-width:720px) {
    .g2   { grid-template-columns:1.1fr 1fr; }
    .g2eq { grid-template-columns:1fr 1fr; }
  }

  /* KPI grid — auto-fit, 2 cols on mobile, up to 6 on desktop */
  .gkpi { display:grid; gap:12px; grid-template-columns:repeat(auto-fit,minmax(130px,1fr)); }

  /* Section layout */
  .sec  { padding: 56px clamp(16px,4vw,28px); }
  .wrap { max-width:980px; margin:0 auto; }
`;

/* ─── Pipeline paths — viewBox 0 0 740 264 ────────────────────────────────── */
const PIPES=[
  {d:"M120,53  C138,53  138,70  152,70",  c:CY,dur:2.0,b:[0,   1.0 ]},
  {d:"M120,107 C138,107 138,70  152,70",  c:CY,dur:2.2,b:[0.5, 1.5 ]},
  {d:"M120,161 C138,161 138,190 152,190", c:AM,dur:2.1,b:[0.3, 1.35]},
  {d:"M120,215 C138,215 138,190 152,190", c:AM,dur:2.3,b:[0.8, 1.8 ]},
  {d:"M264,70  C280,70  280,44  296,44",  c:CY,dur:1.9,b:[1.0, 2.0 ]},
  {d:"M264,70  C280,70  280,130 296,130", c:CY,dur:2.0,b:[1.3, 2.3 ]},
  {d:"M264,190 C280,190 280,130 296,130", c:AM,dur:1.8,b:[1.2, 2.2 ]},
  {d:"M264,190 C280,190 280,216 296,216", c:AM,dur:2.1,b:[1.5, 2.5 ]},
  {d:"M410,44  C428,44  428,130 444,130", c:GN,dur:1.8,b:[2.0, 3.0 ]},
  {d:"M410,130 L444,130",                 c:GN,dur:1.5,b:[2.2, 3.2 ]},
  {d:"M410,216 C428,216 428,130 444,130", c:GN,dur:1.8,b:[2.4, 3.4 ]},
  {d:"M568,104 C586,104 586,70  600,70",  c:BL,dur:1.7,b:[3.0, 4.0 ]},
  {d:"M568,130 L600,130",                 c:BL,dur:1.6,b:[3.3, 4.3 ]},
  {d:"M568,156 C586,156 586,210 600,210", c:BL,dur:1.8,b:[3.6, 4.6 ]},
];

const DETAIL={
  file:       {title:"File / SFTP Delivery",         tag:"AWS Lambda · S3 · SFTP",                 metric:"Multi-client burst delivery",    body:"Lambda-triggered report delivery to client S3 and SFTP — burst logic for multi-client, multi-template file distribution with zero SLA breaches."},
  api:        {title:"REST API Plugin",               tag:"Custom Plugins · Payload Contracts",      metric:"End-to-end validated",            body:"Defined specs for custom API plugins enabling direct on-schedule client integration. REST payload contracts documented and validated end-to-end with engineering."},
  db:         {title:"Source Record Ingestion",       tag:"Claims · Wellness · Broker · Biometrics", metric:"5 source systems unified",        body:"Defined requirements for ingesting member records from five source systems for MDM identity resolution into a single canonical Golden Record."},
  batch:      {title:"Batch / EFT Ingestion",         tag:"EFT · Airflow DAGs · Scheduled",          metric:"50% processing time cut",         body:"Configured ops-layer field mapping and client-specific Airflow DAG sequencing for scheduled file-based ingestion. Processing time cut 50%."},
  kafka:      {title:"Apache Kafka",                  tag:"Real-time Streaming · AWS MSK",           metric:"< 2s end-to-end latency",         body:"Led requirements for real-time event ingestion via Kafka on AWS MSK — member event streaming with sub-2-second end-to-end latency at enterprise scale."},
  airflow:    {title:"Apache Airflow",                tag:"DAG Orchestration · AWS · Batch",         metric:"50% processing time cut",         body:"Led requirements for scheduled ingestion via Airflow on AWS. Configured client-specific DAG sequencing and ops-layer field mapping — halving processing time."},
  claims_eng: {title:"Claims Processing Engine",      tag:"AWS Lambda · Claims Transformation",      metric:"Real-time claims refinement",     body:"Domain-specific layer transforming and enriching raw claims data — business rules, field validation, member linkage — before refined records land in Snowflake."},
  rewards_eng:{title:"Rewards Processing Engine",     tag:"AWS Lambda · Rewards Logic",              metric:"Per-member rewards accuracy",     body:"Processes rewards data — points calculation, benefit eligibility, reward status — so each member's rewards view on the platform is always current."},
  bio_eng:    {title:"Biometrics Processing Engine",  tag:"AWS Lambda · Health Metrics · HIPAA",     metric:"HIPAA-safe biometric enrichment", body:"PHI-safe transformations on biometric data — normalising health metrics, applying clinical thresholds — under HIPAA governance before loading to Snowflake."},
  snow:       {title:"Snowflake Data Warehouse",      tag:"Governance · Data Contracts · DDL",       metric:"Single source of truth",          body:"Primary BA for Snowflake — defined table structures, data contracts, and governed dataset exposure across platform UI, MSTR, and Power BI."},
  pbi:        {title:"Power BI",                      tag:"Enterprise Dashboards · HIPAA Reports",   metric:"Executive reporting layer",       body:"Governed Snowflake dataset exposure through Power BI. Built HIPAA-compliant dashboards enabling data-driven decisions for a Fortune-class health insurer."},
  mstr:       {title:"MicroStrategy (MSTR)",          tag:"Platform BI · Report Automation",         metric:"HIPAA-compliant delivery",        body:"Governed dataset exposure through MicroStrategy. Defined report templates and automated scheduled delivery for the healthcare client."},
  tableau:    {title:"Tableau",                       tag:"Analytics · Ad Viewership · US Clients",  metric:"75% faster reporting",            body:"Designed Tableau dashboards optimising ad viewership analysis — cutting reporting time 75% and supporting 30% revenue uplift for AdCuratio."},
};

const MDM_SRC=[
  {label:"CLAIMS",    c:CY,cy:42 },
  {label:"WELLNESS",  c:GN,cy:102},
  {label:"BROKER",    c:AM,cy:162},
  {label:"REWARDS",   c:PU,cy:222},
  {label:"BIOMETRICS",c:BL,cy:282},
];

const TIMELINE=[
  {color:CY,period:"May 2024 – Present", co:"CLOUDANGLES",    role:"Senior Business Analyst",type:"Healthcare · AWS · AI", headline:"Back-to-back 5★ · 2 promotions in 6 months",    tags:["MDM","Kafka","Airflow","Snowflake","Lambda","HIPAA"]},
  {color:PU,period:"Apr 2022 – May 2024",co:"ALGOWORKS",      role:"Business Analyst",       type:"AI · Enterprise SaaS",  headline:"98% sprint on-time · GPT-4 chatbot shipped",     tags:["GPT-4","Prompt Eng","WMS Migration","Power BI"]},
  {color:AM,period:"Apr 2021 – Apr 2022",co:"ADCURATIO MEDIA",role:"Business Analyst",       type:"Ad Tech · SaaS · US",   headline:"Reporting time −75% · Revenue grew +30%",        tags:["Tableau","Google Data Studio","Segmentation"]},
  {color:GN,period:"May 2019 – Mar 2021",co:"AAVAS FINANCIERS",role:"Business Analyst",      type:"NBFC · Fintech · B2C",  headline:"User adoption +40% · B2C app launched mid-COVID",tags:["Credit Automation","Mobile App","MySQL Dashboards"]},
];

const AI_BARS=[
  {label:"Role-Based Prompt Engineering",   pct:88,color:PU,delay:0   },
  {label:"GPT-4 Chatbot Delivery",          pct:86,color:PU,delay:.07 },
  {label:"Use Case & Training Data Design", pct:80,color:CY,delay:.14 },
  {label:"MCP / API Plugin Integration",    pct:74,color:CY,delay:.21 },
  {label:"Snowflake + AWS Architecture",    pct:88,color:BL,delay:.28 },
  {label:"HIPAA Data Governance",           pct:85,color:AM,delay:.35 },
];

/* ─── Hooks ─────────────────────────────────────────────────────────────────── */
function useOnScreen(ref,thr=0.08){
  const[on,setOn]=useState(false);
  useEffect(()=>{
    const o=new IntersectionObserver(([e])=>{if(e.isIntersecting)setOn(true);},{threshold:thr});
    if(ref.current)o.observe(ref.current);
    return()=>o.disconnect();
  },[]);
  return on;
}

/* ─── Primitives ─────────────────────────────────────────────────────────────── */
function Reveal({children,delay=0,style={}}){
  const r=useRef();const on=useOnScreen(r);
  return(
    <div ref={r} style={{opacity:on?1:0,transform:on?"translateY(0)":"translateY(18px)",transition:`opacity .65s ease ${delay}s,transform .65s ease ${delay}s`,...style}}>
      {children}
    </div>
  );
}

function LiveDot({color=GN}){
  return(
    <span style={{position:"relative",display:"inline-block",width:8,height:8,marginRight:7,verticalAlign:"middle",flexShrink:0}}>
      <span style={{position:"absolute",inset:0,borderRadius:"50%",background:color,animation:"ping 2s ease-out infinite",opacity:.4}}/>
      <span style={{display:"block",width:8,height:8,borderRadius:"50%",background:color}}/>
    </span>
  );
}

function Pill({label,color}){
  return(
    <span style={{display:"inline-block",fontSize:9,fontFamily:MONO,padding:"2px 7px",borderRadius:2,margin:"0 4px 4px 0",background:`${color}12`,border:`1px solid ${color}38`,color,letterSpacing:.5,whiteSpace:"nowrap"}}>
      {label}
    </span>
  );
}

function SectionLabel({text,color=CY}){
  return(
    <div style={{display:"flex",alignItems:"center",gap:10,marginBottom:10}}>
      <div style={{width:3,height:14,background:color,borderRadius:2,flexShrink:0}}/>
      <span style={{fontFamily:MONO,fontSize:10,color,letterSpacing:2}}>{text}</span>
    </div>
  );
}

function AnimCount({target,suffix="",prefix="",dec=0}){
  const r=useRef();const on=useOnScreen(r,.15);
  const[v,setV]=useState(0);
  useEffect(()=>{
    if(!on)return;
    let i=0;
    const id=setInterval(()=>{
      i++;const ease=1-Math.pow(1-i/60,3);
      setV(dec?parseFloat((ease*target).toFixed(dec)):Math.round(ease*target));
      if(i>=60){setV(target);clearInterval(id);}
    },25);
    return()=>clearInterval(id);
  },[on]);
  return <span ref={r}>{prefix}{dec?v.toFixed(dec):v.toLocaleString()}{suffix}</span>;
}

function SkillBar({label,pct,color,delay=0}){
  const r=useRef();const on=useOnScreen(r,.05);
  return(
    <div ref={r} style={{marginBottom:18}}>
      <div style={{display:"flex",justifyContent:"space-between",marginBottom:6,gap:8}}>
        <span style={{fontFamily:MONO,fontSize:10.5,color:TXT}}>{label}</span>
        <span style={{fontFamily:MONO,fontSize:9,color,flexShrink:0}}>{pct}</span>
      </div>
      <div style={{background:DIM,height:3,borderRadius:2,overflow:"hidden"}}>
        <div style={{height:"100%",borderRadius:2,background:color,width:on?`${pct}%`:"0%",transition:`width 1.5s cubic-bezier(.22,1,.36,1) ${delay}s`,boxShadow:`0 0 9px ${color}70`}}/>
      </div>
    </div>
  );
}

/* ─── Pipeline SVG ───────────────────────────────────────────────────────────── */
function PipelineSVG({active,onNode}){
  const isA=id=>active===id;
  const tog=id=>onNode(id===active?null:id);
  const dim=id=>({opacity:active&&!isA(id)?.35:1,cursor:"pointer",transition:"opacity .2s"});

  const SRCS=[
    {id:"file", label:"FILE/SFTP",sub:"S3 · EFT",        cy:53 },
    {id:"api",  label:"REST API", sub:"Plugins",          cy:107},
    {id:"db",   label:"DB SOURCE",sub:"Claims · Wellness",cy:161},
    {id:"batch",label:"BATCH/EFT",sub:"Scheduled",        cy:215},
  ];
  const DOMS=[
    {id:"claims_eng", label:"CLAIMS",    sub:"Engine",cy:44, color:CY},
    {id:"rewards_eng",label:"REWARDS",   sub:"Engine",cy:130,color:PU},
    {id:"bio_eng",    label:"BIOMETRICS",sub:"Engine",cy:216,color:GN},
  ];
  const BIS=[
    {id:"pbi",    label:"POWER BI",c:AM,cy:70 },
    {id:"mstr",   label:"MSTR",    c:CY,cy:130},
    {id:"tableau",label:"TABLEAU", c:BL,cy:210},
  ];

  return(
    <svg viewBox="0 0 740 264" style={{display:"block",width:"100%",height:"auto"}}>
      <defs>
        <filter id="glow" x="-120%" y="-120%" width="340%" height="340%">
          <feGaussianBlur in="SourceGraphic" stdDeviation="2.8" result="b"/>
          <feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge>
        </filter>
      </defs>

      {PIPES.map((p,i)=>(
        <path key={i} d={p.d} fill="none" stroke={p.c} strokeWidth={1} strokeDasharray="4 6" opacity={.1}/>
      ))}
      {PIPES.map((p,pi)=>
        p.b.map((begin,bi)=>(
          <circle key={`${pi}-${bi}`} r={3.8} fill={p.c} filter="url(#glow)">
            <animateMotion dur={`${p.dur}s`} repeatCount="indefinite" begin={`${begin}s`} path={p.d}/>
          </circle>
        ))
      )}

      {/* Sources */}
      {SRCS.map(n=>(
        <g key={n.id} onClick={()=>tog(n.id)} style={dim(n.id)}>
          <rect x={0} y={n.cy-19} width={120} height={38} rx={4} fill={CARD} stroke={isA(n.id)?CY:BD} strokeWidth={isA(n.id)?1.2:.5}/>
          {isA(n.id)&&<rect x={0} y={n.cy-19} width={3} height={38} rx={1} fill={CY}/>}
          <text x={60} y={n.cy-4} textAnchor="middle" dominantBaseline="central" fill={isA(n.id)?TXT:SUB} fontSize={9.5} fontFamily={MONO}>{n.label}</text>
          <text x={60} y={n.cy+10} textAnchor="middle" dominantBaseline="central" fill={GHOST} fontSize={8} fontFamily={MONO}>{n.sub}</text>
        </g>
      ))}

      {/* Kafka */}
      <g onClick={()=>tog("kafka")} style={dim("kafka")}>
        <rect x={152} y={44} width={112} height={52} rx={6} fill={isA("kafka")?`${CY}14`:DIM} stroke={isA("kafka")?CY:BD} strokeWidth={isA("kafka")?1.3:.5}/>
        {isA("kafka")&&<rect x={152} y={44} width={3} height={52} rx={1} fill={CY}/>}
        <text x={208} y={67} textAnchor="middle" dominantBaseline="central" fill={isA("kafka")?CY:SUB} fontSize={11} fontFamily={MONO} fontWeight="600">KAFKA</text>
        <text x={208} y={84} textAnchor="middle" dominantBaseline="central" fill={GHOST} fontSize={8.5} fontFamily={MONO}>Real-time Stream</text>
      </g>

      {/* Airflow */}
      <g onClick={()=>tog("airflow")} style={dim("airflow")}>
        <rect x={152} y={164} width={112} height={52} rx={6} fill={isA("airflow")?`${AM}14`:DIM} stroke={isA("airflow")?AM:BD} strokeWidth={isA("airflow")?1.3:.5}/>
        {isA("airflow")&&<rect x={152} y={164} width={3} height={52} rx={1} fill={AM}/>}
        <text x={208} y={187} textAnchor="middle" dominantBaseline="central" fill={isA("airflow")?AM:SUB} fontSize={11} fontFamily={MONO} fontWeight="600">AIRFLOW</text>
        <text x={208} y={204} textAnchor="middle" dominantBaseline="central" fill={GHOST} fontSize={8.5} fontFamily={MONO}>DAG Orchestration</text>
      </g>

      {/* Domain Processing */}
      {DOMS.map(n=>(
        <g key={n.id} onClick={()=>tog(n.id)} style={dim(n.id)}>
          <rect x={296} y={n.cy-20} width={114} height={40} rx={5} fill={isA(n.id)?`${n.color}14`:DIM} stroke={isA(n.id)?n.color:BD} strokeWidth={isA(n.id)?1.3:.5}/>
          {isA(n.id)&&<rect x={296} y={n.cy-20} width={3} height={40} rx={1} fill={n.color}/>}
          <text x={353} y={n.cy-5} textAnchor="middle" dominantBaseline="central" fill={isA(n.id)?n.color:SUB} fontSize={9.5} fontFamily={MONO} fontWeight="600">{n.label}</text>
          <text x={353} y={n.cy+9} textAnchor="middle" dominantBaseline="central" fill={GHOST} fontSize={8} fontFamily={MONO}>{n.sub}</text>
        </g>
      ))}

      {/* Snowflake */}
      <g onClick={()=>tog("snow")} style={dim("snow")}>
        <rect x={444} y={76} width={124} height={108} rx={8} fill={isA("snow")?`${BL}14`:DIM} stroke={isA("snow")?BL:BD} strokeWidth={isA("snow")?1.5:.7}/>
        {isA("snow")&&<rect x={444} y={76} width={3} height={108} rx={1} fill={BL}/>}
        <text x={506} y={114} textAnchor="middle" dominantBaseline="central" fill={isA("snow")?BL:SUB} fontSize={9} fontFamily={MONO} fontWeight="600" letterSpacing={1.5}>❄ SNOWFLAKE</text>
        <text x={506} y={133} textAnchor="middle" dominantBaseline="central" fill={isA("snow")?TXT:GHOST} fontSize={11} fontFamily={MONO} fontWeight="500">Data Warehouse</text>
        <text x={506} y={158} textAnchor="middle" dominantBaseline="central" fill={GHOST} fontSize={8} fontFamily={MONO}>Governance · Contracts</text>
      </g>

      {/* BI nodes */}
      {BIS.map(n=>(
        <g key={n.id} onClick={()=>tog(n.id)} style={dim(n.id)}>
          <rect x={600} y={n.cy-20} width={116} height={40} rx={4} fill={isA(n.id)?`${n.c}12`:DIM} stroke={isA(n.id)?n.c:BD} strokeWidth={isA(n.id)?1.3:.5}/>
          {isA(n.id)&&<rect x={600} y={n.cy-20} width={3} height={40} rx={1} fill={n.c}/>}
          <text x={658} y={n.cy-5} textAnchor="middle" dominantBaseline="central" fill={isA(n.id)?n.c:SUB} fontSize={10} fontFamily={MONO} fontWeight="600">{n.label}</text>
          <text x={658} y={n.cy+9} textAnchor="middle" dominantBaseline="central" fill={GHOST} fontSize={8} fontFamily={MONO}>
            {n.id==="pbi"?"Enterprise BI":n.id==="mstr"?"MicroStrategy":"Analytics"}
          </text>
        </g>
      ))}

      {[["SOURCES",60],["INGESTION",208],["PROCESSING",353],["SNOWFLAKE",506],["BI LAYER",658]].map(([l,x])=>(
        <text key={l} x={x} y={256} textAnchor="middle" fill={GHOST} fontSize={7.5} fontFamily={MONO} letterSpacing={2}>{l}</text>
      ))}
    </svg>
  );
}

/* ─── Sections ───────────────────────────────────────────────────────────────── */
function PipelineSection(){
  const[active,setActive]=useState(null);
  const[rec,setRec]=useState(2_418_702);
  useEffect(()=>{
    const id=setInterval(()=>setRec(r=>r+Math.floor(Math.random()*80+40)),900);
    return()=>clearInterval(id);
  },[]);
  const detail=active?DETAIL[active]:null;
  const DC={kafka:CY,airflow:AM,snow:BL,pbi:AM,mstr:CY,tableau:BL,file:SUB,api:SUB,db:PU,batch:AM,claims_eng:CY,rewards_eng:PU,bio_eng:GN};
  const dc=DC[active]??CY;

  return(
    <section style={{paddingBottom:56}}>
      {/* Stats bar — scrolls horizontally on very small screens */}
      <div style={{overflowX:"auto",WebkitOverflowScrolling:"touch",display:"flex",alignItems:"center",gap:20,padding:`10px clamp(16px,4vw,24px)`,borderTop:`1px solid ${BD}`,borderBottom:`1px solid ${BD}`,background:S2,whiteSpace:"nowrap"}}>
        <div style={{display:"flex",alignItems:"center",gap:4,flexShrink:0}}>
          <LiveDot color={GN}/>
          <span style={{fontFamily:MONO,fontSize:9,color:GN,letterSpacing:2}}>PIPELINE LIVE</span>
        </div>
        {[
          {l:"RECORDS PROCESSED",v:rec.toLocaleString()},
          {l:"THROUGHPUT",v:"12.4K / sec"},
          {l:"P99 LATENCY",v:"< 2 sec"},
          {l:"HIPAA",v:"✓ COMPLIANT"},
        ].map(s=>(
          <div key={s.l} style={{borderLeft:`1px solid ${BD}`,paddingLeft:18,flexShrink:0}}>
            <div style={{fontFamily:MONO,fontSize:7.5,color:SUB,letterSpacing:1.5,marginBottom:2}}>{s.l}</div>
            <div style={{fontFamily:MONO,fontSize:11,color:TXT}}>{s.v}</div>
          </div>
        ))}
      </div>

      <div className="wrap" style={{padding:`32px clamp(16px,4vw,28px) 0`}}>
        <Reveal>
          <SectionLabel text="ETL · AWS · DUAL-MODE INGESTION" color={CY}/>
          <div style={{fontFamily:DISP,fontSize:"clamp(22px,3.5vw,36px)",fontWeight:700,color:TXT,letterSpacing:1,marginBottom:8}}>
            End-to-End Data Pipeline
          </div>
          <p style={{fontFamily:MONO,fontSize:10.5,color:SUB,lineHeight:1.85,marginBottom:20,maxWidth:620}}>
            Kafka streaming and Airflow batch feed domain processing engines — Claims, Rewards, Biometrics — each refining data before Snowflake.
            Governed output to Power BI, MSTR, and Tableau.{" "}
            <span style={{color:CY}}>Click any node.</span>
          </p>
        </Reveal>

        {/* Pipeline diagram — minWidth forces scroll on small screens, scales on large */}
        <Reveal delay={.1} style={{background:S2,border:`1px solid ${BD}`,borderRadius:12,padding:"20px 14px 14px",marginBottom:12,overflowX:"auto",WebkitOverflowScrolling:"touch"}}>
          <div style={{minWidth:520}}>
            <PipelineSVG active={active} onNode={setActive}/>
          </div>
        </Reveal>

        {/* Detail drawer */}
        <div style={{background:detail?CARD:DIM,border:`1px solid ${detail?dc+"40":BD}`,borderLeft:`3px solid ${detail?dc:BD}`,borderRadius:8,padding:"16px 18px",minHeight:76,transition:"background .3s,border-color .3s"}}>
          {detail?(
            <div style={{display:"grid",gridTemplateColumns:"minmax(0,1fr) auto",gap:14,alignItems:"start"}}>
              <div>
                <div style={{fontFamily:MONO,fontSize:8,color:dc,letterSpacing:2.5,marginBottom:6}}>{detail.tag}</div>
                <div style={{fontFamily:DISP,fontSize:16,fontWeight:700,color:TXT,marginBottom:8}}>{detail.title}</div>
                <div style={{fontFamily:MONO,fontSize:10.5,color:SUB,lineHeight:1.75}}>{detail.body}</div>
              </div>
              <div style={{background:`${dc}0e`,border:`1px solid ${dc}30`,borderRadius:6,padding:"12px 14px",minWidth:118,textAlign:"center",flexShrink:0}}>
                <div style={{fontFamily:MONO,fontSize:7.5,color:SUB,letterSpacing:1.5,marginBottom:6}}>KEY METRIC</div>
                <div style={{fontFamily:DISP,fontSize:12,fontWeight:700,color:dc,lineHeight:1.4}}>{detail.metric}</div>
              </div>
            </div>
          ):(
            <div style={{fontFamily:MONO,fontSize:10,color:GHOST,textAlign:"center",paddingTop:10}}>
              ↑ Click any node to see what was built and the outcome
            </div>
          )}
        </div>
      </div>
    </section>
  );
}

function MDMSection(){
  return(
    <section className="sec" style={{background:S1,borderTop:`1px solid ${BD}`}}>
      <div className="wrap">
        <Reveal>
          <SectionLabel text="MDM · IDENTITY RESOLUTION · GOLDEN RECORD" color={PU}/>
          <div style={{fontFamily:DISP,fontSize:"clamp(22px,3.5vw,36px)",fontWeight:700,color:TXT,letterSpacing:1,marginBottom:8}}>
            Healthcare Master Data Management
          </div>
          <p style={{fontFamily:MONO,fontSize:10.5,color:SUB,lineHeight:1.85,marginBottom:32,maxWidth:600}}>
            Member identity resolution across five source systems — deterministic and probabilistic matching — unified into a PHI-governed Golden Record. Canonical Master Member ID propagated end-to-end. Zero data loss. HIPAA compliant.
          </p>
        </Reveal>
        <div className="g2">
          <Reveal style={{background:S2,border:`1px solid ${BD}`,borderRadius:12,padding:"20px 12px"}}>
            <svg viewBox="0 0 490 330" style={{width:"100%",height:"auto"}}>
              <defs>
                <filter id="mf" x="-120%" y="-120%" width="340%" height="340%">
                  <feGaussianBlur in="SourceGraphic" stdDeviation="3" result="b"/>
                  <feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge>
                </filter>
                <filter id="gf2" x="-120%" y="-120%" width="340%" height="340%">
                  <feGaussianBlur in="SourceGraphic" stdDeviation="6" result="b"/>
                  <feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge>
                </filter>
              </defs>
              {MDM_SRC.map((src,idx)=>{
                const pathD=`M120,${src.cy} C175,${src.cy} 175,170 210,170`;
                return(
                  <g key={src.label}>
                    <rect x={0} y={src.cy-20} width={120} height={40} rx={4} fill={`${src.c}0c`} stroke={`${src.c}40`} strokeWidth={.7}/>
                    <text x={60} y={src.cy-4} textAnchor="middle" dominantBaseline="central" fill={src.c} fontSize={9.5} fontFamily={MONO} fontWeight="500">{src.label}</text>
                    <text x={60} y={src.cy+10} textAnchor="middle" dominantBaseline="central" fill={GHOST} fontSize={8} fontFamily={MONO}>Source Record</text>
                    <path d={pathD} fill="none" stroke={src.c} strokeWidth={1} strokeDasharray="4 5" opacity={.12}/>
                    {[0,.72,1.44].map((delay,j)=>(
                      <circle key={j} r={3.5} fill={src.c} filter="url(#mf)">
                        <animateMotion dur="2.6s" repeatCount="indefinite" begin={`${delay+idx*0.3}s`} path={pathD}/>
                      </circle>
                    ))}
                  </g>
                );
              })}
              <rect x={210} y={122} width={130} height={96} rx={8} fill={`${PU}10`} stroke={`${PU}60`} strokeWidth={1.5}/>
              <rect x={210} y={122} width={3} height={96} rx={1} fill={PU}/>
              <text x={275} y={153} textAnchor="middle" dominantBaseline="central" fill={PU} fontSize={10} fontFamily={MONO} fontWeight="600" letterSpacing={1}>IDENTITY</text>
              <text x={275} y={167} textAnchor="middle" dominantBaseline="central" fill={PU} fontSize={10} fontFamily={MONO} fontWeight="600" letterSpacing={1}>RESOLUTION</text>
              <text x={275} y={189} textAnchor="middle" dominantBaseline="central" fill={SUB} fontSize={8} fontFamily={MONO}>Deterministic</text>
              <text x={275} y={203} textAnchor="middle" dominantBaseline="central" fill={SUB} fontSize={8} fontFamily={MONO}>Probabilistic</text>
              <path d="M340,170 L368,170" fill="none" stroke={AM} strokeWidth={1} strokeDasharray="3 4" opacity={.18}/>
              {[0,.45,.9].map((d,j)=>(
                <circle key={j} r={3.5} fill={AM} filter="url(#mf)">
                  <animateMotion dur="1.2s" repeatCount="indefinite" begin={`${d}s`} path="M340,170 L368,170"/>
                </circle>
              ))}
              <rect x={368} y={140} width={112} height={60} rx={8} fill={`${AM}18`} stroke={AM} strokeWidth={1.5}/>
              <rect x={368} y={140} width={3} height={60} rx={1} fill={AM}/>
              <circle cx={388} cy={170} r={5} fill="none" stroke={AM} strokeWidth={1} opacity={.5}/>
              <circle cx={388} cy={170} r={2} fill={AM} filter="url(#gf2)"/>
              <text x={436} y={163} textAnchor="middle" dominantBaseline="central" fill={AM} fontSize={11} fontFamily={MONO} fontWeight="700">GOLDEN</text>
              <text x={436} y={179} textAnchor="middle" dominantBaseline="central" fill={AM} fontSize={11} fontFamily={MONO} fontWeight="700">RECORD</text>
              <text x={424} y={222} textAnchor="middle" fill={SUB} fontSize={8} fontFamily={MONO}>canonical_master_id</text>
              <text x={424} y={236} textAnchor="middle" fill={GHOST} fontSize={7.5} fontFamily={MONO}>propagated end-to-end</text>
            </svg>
          </Reveal>
          <div style={{display:"flex",flexDirection:"column",gap:12}}>
            <Reveal delay={.1} style={{background:`${AM}0c`,border:`1px solid ${AM}44`,borderRadius:10,padding:"16px 18px"}}>
              <div style={{fontFamily:MONO,fontSize:8,color:AM,letterSpacing:2.5,marginBottom:7}}>OUTPUT</div>
              <div style={{fontFamily:DISP,fontSize:18,fontWeight:700,color:TXT,marginBottom:7}}>Master Member ID</div>
              <div style={{fontFamily:MONO,fontSize:10.5,color:SUB,lineHeight:1.72}}>Canonical identifier propagated across all downstream products — claims, wellness, reporting, analytics.</div>
            </Reveal>
            {[
              {label:"DETERMINISTIC",    desc:"SSN fragment · DOB · Member ID",                    c:CY},
              {label:"PROBABILISTIC",    desc:"Weighted name · Address · Demographic scoring",      c:PU},
              {label:"PHI GOVERNANCE",   desc:"HIPAA · Audit trails · Access tiers · Zero loss",   c:RD},
              {label:"5 SOURCE SYSTEMS", desc:"Claims · Wellness · Broker · Rewards · Biometrics", c:GN},
            ].map((item,i)=>(
              <Reveal key={item.label} delay={.12+i*.08} style={{background:CARD,borderLeft:`3px solid ${item.c}`,border:`1px solid ${item.c}20`,borderRadius:6,padding:"12px 16px"}}>
                <div style={{fontFamily:MONO,fontSize:8,color:item.c,letterSpacing:2,marginBottom:5}}>{item.label}</div>
                <div style={{fontFamily:MONO,fontSize:10.5,color:SUB}}>{item.desc}</div>
              </Reveal>
            ))}
          </div>
        </div>
      </div>
    </section>
  );
}

function KPISection(){
  const KPIS=[
    {l:"PIPELINE UPTIME",  v:99.2,suf:"%",  dec:1,c:CY},
    {l:"MDM MATCH RATE",   v:94.7,suf:"%",  dec:1,c:AM},
    {l:"PROCESSING SPEED", v:50,  suf:"% ↓",dec:0,c:GN},
    {l:"DPIs RESOLVED",    v:79,  suf:"",   dec:0,c:PU},
    {l:"REPORTING SPEED",  v:75,  suf:"% ↓",dec:0,c:BL},
    {l:"SPRINT ON-TIME",   v:98,  suf:"%",  dec:0,c:CY},
  ];
  return(
    <section className="sec" style={{borderTop:`1px solid ${BD}`}}>
      <div className="wrap">
        <Reveal>
          <SectionLabel text="IMPACT METRICS" color={GN}/>
          <div style={{fontFamily:DISP,fontSize:"clamp(22px,3.5vw,36px)",fontWeight:700,color:TXT,letterSpacing:1,marginBottom:32}}>
            Numbers That Mattered
          </div>
        </Reveal>
        <div className="gkpi">
          {KPIS.map((k,i)=>(
            <Reveal key={k.l} delay={i*.055} style={{background:S2,borderTop:`2px solid ${k.c}`,border:`1px solid ${k.c}20`,borderRadius:8,padding:"18px 14px"}}>
              <div style={{fontFamily:MONO,fontSize:7.5,color:SUB,letterSpacing:1.5,marginBottom:10,lineHeight:1.4}}>{k.l}</div>
              <div style={{fontFamily:MONO,fontSize:"clamp(24px,3vw,36px)",fontWeight:500,color:k.c,lineHeight:1}}>
                <AnimCount target={k.v} suffix={k.suf} dec={k.dec}/>
              </div>
            </Reveal>
          ))}
        </div>
      </div>
    </section>
  );
}

function AISection(){
  return(
    <section className="sec" style={{background:S1,borderTop:`1px solid ${BD}`}}>
      <div className="wrap">
        <Reveal>
          <SectionLabel text="AI KNOWLEDGE · TECHNICAL DEPTH" color={PU}/>
          <div style={{fontFamily:DISP,fontSize:"clamp(22px,3.5vw,36px)",fontWeight:700,color:TXT,letterSpacing:1,marginBottom:32}}>
            AI & Technical Expertise
          </div>
        </Reveal>
        <div className="g2eq">
          <div>
            {AI_BARS.map(b=><SkillBar key={b.label} label={b.label} pct={b.pct} color={b.color} delay={b.delay}/>)}
          </div>
          <div style={{display:"flex",flexDirection:"column",gap:14}}>
            {[
              {tag:"GPT-4 CHATBOT DELIVERY",      c:PU,body:"Led BA for a GPT-4 sales enablement chatbot — role-based prompt engineering per persona, training from past delivery data. Enabled pitch deck and proposal generation at scale."},
              {tag:"PROBABILISTIC MDM MATCHING",   c:CY,body:"Integrated AI-driven probabilistic member matching into healthcare MDM — weighted scoring across name, address, and demographics for intelligent deduplication at enterprise scale."},
              {tag:"MCP · API PLUGIN INTEGRATION", c:GN,body:"Configured MCP server integrations and custom API plugins for direct on-schedule client integration. REST payload contracts documented and validated end-to-end with engineering."},
            ].map((item,i)=>(
              <Reveal key={item.tag} delay={i*.09} style={{background:CARD,borderLeft:`3px solid ${item.c}`,border:`1px solid ${item.c}20`,borderRadius:6,padding:"14px 16px"}}>
                <div style={{fontFamily:MONO,fontSize:8,color:item.c,letterSpacing:2,marginBottom:7}}>{item.tag}</div>
                <div style={{fontFamily:MONO,fontSize:10.5,color:SUB,lineHeight:1.72}}>{item.body}</div>
              </Reveal>
            ))}
          </div>
        </div>
      </div>
    </section>
  );
}

function TimelineSection(){
  return(
    <section className="sec" style={{borderTop:`1px solid ${BD}`}}>
      <div className="wrap" style={{maxWidth:720}}>
        <Reveal>
          <SectionLabel text="CAREER TIMELINE · 2019 → 2025" color={CY}/>
          <div style={{fontFamily:DISP,fontSize:"clamp(22px,3.5vw,36px)",fontWeight:700,color:TXT,letterSpacing:1,marginBottom:40}}>
            6+ Years · 4 Companies
          </div>
        </Reveal>
        <div style={{position:"relative"}}>
          <div style={{position:"absolute",left:22,top:6,bottom:6,width:1,background:`linear-gradient(${BD},${DIM},transparent)`}}/>
          {TIMELINE.map((t,i)=>(
            <Reveal key={t.co} delay={i*.09} style={{display:"flex",gap:20,marginBottom:20}}>
              <div style={{flexShrink:0,width:14,height:14,borderRadius:"50%",marginTop:8,marginLeft:16,background:t.color,boxShadow:`0 0 12px ${t.color}80`,position:"relative",zIndex:1}}/>
              <div style={{flex:1,minWidth:0,background:S2,borderLeft:`3px solid ${t.color}`,border:`1px solid ${t.color}18`,borderRadius:8,padding:"14px 16px"}}>
                <div style={{display:"flex",justifyContent:"space-between",alignItems:"flex-start",gap:8,flexWrap:"wrap",marginBottom:3}}>
                  <div style={{fontFamily:DISP,fontSize:16,fontWeight:700,color:TXT,letterSpacing:1}}>{t.co}</div>
                  <div style={{fontFamily:MONO,fontSize:8.5,color:SUB,flexShrink:0}}>{t.period}</div>
                </div>
                <div style={{fontFamily:MONO,fontSize:9,color:t.color,marginBottom:6,letterSpacing:1}}>{t.role} · {t.type}</div>
                <div style={{fontFamily:MONO,fontSize:10.5,color:SUB,marginBottom:10}}>{t.headline}</div>
                <div style={{display:"flex",flexWrap:"wrap"}}>{t.tags.map(tag=><Pill key={tag} label={tag} color={t.color}/>)}</div>
              </div>
            </Reveal>
          ))}
        </div>
      </div>
    </section>
  );
}

function CTASection(){
  return(
    <section className="sec" style={{textAlign:"center",borderTop:`1px solid ${BD}`,background:S1}}>
      <div style={{maxWidth:500,margin:"0 auto"}}>
        <div style={{fontFamily:MONO,fontSize:9,color:SUB,letterSpacing:3,marginBottom:18}}>OPEN TO OPPORTUNITIES</div>
        <div style={{fontFamily:DISP,fontSize:"clamp(28px,5vw,52px)",fontWeight:700,color:TXT,letterSpacing:2,lineHeight:1.1,marginBottom:14}}>
          Let's build<br/><span style={{color:CY}}>something real.</span>
        </div>
        <p style={{fontFamily:MONO,fontSize:10.5,color:SUB,lineHeight:1.85,marginBottom:36}}>
          Healthcare data · Enterprise ETL · AI product delivery.<br/>
          If you're solving hard data problems — let's connect.
        </p>
        <div style={{display:"flex",gap:12,justifyContent:"center",flexWrap:"wrap"}}>
          <a href="https://linkedin.com/in/aman-sharma-a32577162" target="_blank" rel="noopener noreferrer"
            style={{display:"inline-block",background:"#0a66c2",color:"#fff",padding:"12px 28px",borderRadius:3,textDecoration:"none",fontFamily:DISP,fontWeight:700,fontSize:13,letterSpacing:2}}>
            LinkedIn ↗
          </a>
          <a href="mailto:amansharma03feb@gmail.com"
            style={{display:"inline-block",border:`1px solid ${BD}`,color:SUB,padding:"12px 22px",borderRadius:3,textDecoration:"none",fontFamily:MONO,fontSize:10.5,letterSpacing:1}}>
            amansharma03feb@gmail.com
          </a>
        </div>
        <div style={{fontFamily:MONO,fontSize:8,color:GHOST,marginTop:44,letterSpacing:2}}>
          DESIGNED & BUILT BY AI · AMAN SHARMA © 2025
        </div>
      </div>
    </section>
  );
}

function Nav(){
  const[scrolled,setScrolled]=useState(false);
  useEffect(()=>{
    const fn=()=>setScrolled(window.scrollY>40);
    window.addEventListener("scroll",fn,{passive:true});
    return()=>window.removeEventListener("scroll",fn);
  },[]);
  return(
    <nav style={{position:"sticky",top:0,zIndex:100,background:scrolled?`${BG}f2`:BG,backdropFilter:scrolled?"blur(14px)":"none",borderBottom:`1px solid ${scrolled?BD:"transparent"}`,padding:`0 clamp(16px,4vw,28px)`,display:"flex",alignItems:"center",height:52,transition:"all .3s"}}>
      <div style={{fontFamily:MONO,fontSize:11,color:CY,letterSpacing:2,flex:1,overflow:"hidden",textOverflow:"ellipsis",whiteSpace:"nowrap"}}>
        aman_sharma<span style={{color:SUB}}>.sql</span>
      </div>
      <div style={{display:"flex",alignItems:"center",gap:6,flexShrink:0}}>
        <LiveDot color={GN}/>
        <span style={{fontFamily:MONO,fontSize:9,color:GN,letterSpacing:1.5,whiteSpace:"nowrap"}}>PIPELINE LIVE</span>
      </div>
    </nav>
  );
}

function Hero(){
  const[line,setLine]=useState(0);
  const LINES=[
    "SELECT * FROM career WHERE years_exp >= 6",
    "→ 4 companies · Healthcare · AI · Fintech · AdTech",
    "→ MDM + Kafka + Snowflake + Power BI delivered",
    "→ HIPAA: ✓  5★ rating: ✓ × 2  Promoted: ✓ × 2",
    "→ pipeline_status = 'OPERATIONAL' ■",
  ];
  useEffect(()=>{
    let i=0;
    const id=setInterval(()=>{if(i<LINES.length-1){i++;setLine(i);}else clearInterval(id);},720);
    return()=>clearInterval(id);
  },[]);

  return(
    <div style={{padding:`48px clamp(16px,4vw,28px) 36px`,maxWidth:980,margin:"0 auto"}}>
      <div style={{display:"flex",alignItems:"center",gap:8,marginBottom:26}}>
        <div style={{width:3,height:3,borderRadius:"50%",background:CY}}/>
        <span style={{fontFamily:MONO,fontSize:8,color:SUB,letterSpacing:3}}>CLOUDANGLES · NOIDA · INDIA</span>
      </div>
      <div style={{fontFamily:DISP,fontWeight:700,fontSize:"clamp(44px,9vw,96px)",letterSpacing:2,lineHeight:.92,marginBottom:18}}>
        <div style={{color:TXT}}>AMAN</div>
        <div style={{color:CY}}>SHARMA</div>
      </div>
      <div style={{fontFamily:MONO,fontSize:"clamp(8px,1.4vw,10px)",color:SUB,letterSpacing:2.5,marginBottom:26}}>
        SR. BUSINESS ANALYST · AI & DATA PLATFORMS · HEALTHCARE MDM
      </div>
      {/* Terminal — overflows horizontally on tiny screens, does NOT break page layout */}
      <div style={{background:S2,border:`1px solid ${BD}`,borderRadius:8,padding:"14px 16px",marginBottom:28,maxWidth:560,overflowX:"auto",WebkitOverflowScrolling:"touch"}}>
        <div style={{display:"flex",gap:6,marginBottom:10}}>
          {[RD,AM,GN].map((c,i)=><div key={i} style={{width:8,height:8,borderRadius:"50%",background:c,opacity:.8,flexShrink:0}}/>)}
        </div>
        {LINES.slice(0,line+1).map((l,i)=>(
          <div key={i} style={{fontFamily:MONO,fontSize:"clamp(9px,1.5vw,10.5px)",lineHeight:1.9,color:i===0?CY:GN,whiteSpace:"nowrap"}}>
            {l}{i===line&&<span style={{animation:"blink .8s step-end infinite"}}>▌</span>}
          </div>
        ))}
      </div>
      <div style={{display:"flex",gap:8,flexWrap:"wrap"}}>
        {[["CSPO CERTIFIED",PU],["MBA 2023–2025",CY],["6+ YEARS",GN],["HIPAA COMPLIANT",RD]].map(([l,c])=>(
          <div key={l} style={{fontFamily:MONO,fontSize:"clamp(8px,1.4vw,9px)",color:c,letterSpacing:1,padding:"5px 10px",borderRadius:2,background:`${c}0c`,border:`1px solid ${c}35`,whiteSpace:"nowrap"}}>{l}</div>
        ))}
      </div>
    </div>
  );
}

/* ─── Root — style tag is DIRECTLY in JSX, renders synchronously ────────────── */
export default function Portfolio(){
  return(
    <div style={{background:BG,minHeight:"100vh",color:TXT}}>

      {/* ⚠️ style tag rendered in JSX — applies immediately on first paint */}
      <style>{GLOBAL_CSS}</style>

      <Nav/>
      <Hero/>
      <PipelineSection/>
      <MDMSection/>
      <KPISection/>
      <AISection/>
      <TimelineSection/>
      <CTASection/>
    </div>
  );
}
