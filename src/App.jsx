import { useState, useEffect, useRef } from "react";

// ── Colour system — high contrast, readable on dark background ───────────────
const BG    = "#020d1a";   // page background
const S1    = "#051829";   // section alt
const S2    = "#081e33";   // card surface
const CARD  = "#0d2440";   // raised card
const BD    = "#1e4060";   // border
const DIM   = "#0d2035";   // dimmed node fill

const CY    = "#22d3ee";   // cyan  — Kafka / streaming
const AM    = "#fbbf24";   // amber — Airflow / batch
const GN    = "#4ade80";   // green — domain / output
const PU    = "#c084fc";   // purple — MDM
const BL    = "#60a5fa";   // blue — Snowflake
const RD    = "#f87171";   // red — HIPAA / alerts

// ── Text colours — all WCAG AA compliant on dark backgrounds ─────────────────
const TXT   = "#ffffff";   // pure white — headings, important labels
const BODY  = "#c8dff0";   // light blue-white — body paragraphs
const SUB   = "#8bbdd9";   // readable muted — sub-labels, descriptions
const GHOST = "#5a8aaa";   // visible dim — column labels, minor text

const MONO = `ui-monospace,'Cascadia Code',SFMono,'Fira Mono','Courier New',monospace`;
const DISP = `system-ui,-apple-system,'Segoe UI',Helvetica,Arial,sans-serif`;

// ── Global CSS — injected directly in JSX so it applies on first paint ───────
const CSS = `
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  html { background: ${BG}; }
  body { background: ${BG}; margin: 0; padding: 0; border: none; overflow-x: hidden; }
  #root { background: ${BG}; margin: 0; padding: 0; border: none; min-height: 100vh; }
  ::-webkit-scrollbar { width: 4px; height: 4px; }
  ::-webkit-scrollbar-thumb { background: ${BD}; border-radius: 2px; }
  @keyframes ping  { 0% { transform:scale(1);opacity:.6 } 100% { transform:scale(3);opacity:0 } }
  @keyframes blink { 0%,100% { opacity:1 } 50% { opacity:0 } }

  .g2   { display:grid; gap:24px; grid-template-columns:1fr; align-items:start; }
  .g2eq { display:grid; gap:40px; grid-template-columns:1fr; }
  @media(min-width:720px) {
    .g2   { grid-template-columns:1.15fr 1fr; }
    .g2eq { grid-template-columns:1fr 1fr; }
  }
  .gkpi { display:grid; gap:14px; grid-template-columns:repeat(auto-fit,minmax(140px,1fr)); }
  .sec  { padding: 64px clamp(16px,4vw,32px); }
  .wrap { max-width: 1000px; margin: 0 auto; }
`;

// ── Pipeline paths ───────────────────────────────────────────────────────────
const PIPES = [
  { d:"M120,53  C140,53  140,70  152,70",  c:CY, dur:2.0, b:[0,   1.0 ] },
  { d:"M120,107 C140,107 140,70  152,70",  c:CY, dur:2.2, b:[0.5, 1.5 ] },
  { d:"M120,161 C140,161 140,190 152,190", c:AM, dur:2.1, b:[0.3, 1.35] },
  { d:"M120,215 C140,215 140,190 152,190", c:AM, dur:2.3, b:[0.8, 1.8 ] },
  { d:"M264,70  C282,70  282,132 296,132", c:CY, dur:1.9, b:[1.1, 2.1 ] },
  { d:"M264,190 C282,190 282,132 296,132", c:AM, dur:1.8, b:[1.3, 2.3 ] },
  { d:"M408,132 L438,132",                 c:GN, dur:1.5, b:[2.1, 3.0 ] },
  { d:"M566,106 C584,106 584,72  596,72",  c:BL, dur:1.7, b:[3.0, 4.0 ] },
  { d:"M566,132 L596,132",                 c:BL, dur:1.6, b:[3.3, 4.3 ] },
  { d:"M566,158 C584,158 584,192 596,192", c:BL, dur:1.8, b:[3.6, 4.6 ] },
];

const DETAIL = {
  file:    { title:"File / SFTP Delivery",       tag:"AWS Lambda · S3 · SFTP",                  metric:"Multi-client burst delivery",    body:"Lambda-triggered report delivery to client S3 and SFTP — burst logic for multi-client, multi-template file distribution with zero SLA breaches." },
  api:     { title:"REST API Plugin",             tag:"Custom Plugins · Payload Contracts",       metric:"End-to-end validated",            body:"Defined specs for custom API plugins enabling direct on-schedule client integration. REST payload contracts documented and validated end-to-end with engineering." },
  db:      { title:"Source Record Ingestion",     tag:"Claims · Wellness · Broker · Biometrics",  metric:"5 source systems unified",        body:"Defined requirements for ingesting member records from five source systems for MDM identity resolution into a single canonical Golden Record." },
  batch:   { title:"Batch / EFT Ingestion",       tag:"EFT · Airflow DAGs · Scheduled",           metric:"50% processing time cut",         body:"Configured ops-layer field mapping and client-specific Airflow DAG sequencing for scheduled ingestion. Processing time cut 50% across the pipeline." },
  kafka:   { title:"Apache Kafka",                tag:"Real-time Streaming · AWS MSK",            metric:"< 2s end-to-end latency",         body:"Led requirements for real-time event ingestion via Kafka on AWS MSK — member event streaming with sub-2-second latency at enterprise scale." },
  airflow: { title:"Apache Airflow",              tag:"DAG Orchestration · AWS · Batch",          metric:"50% processing time cut",         body:"Led requirements for scheduled ingestion via Airflow on AWS. Configured client-specific DAG sequencing and field mapping — halving processing time." },
  domain:  { title:"Domain Processing Layer",     tag:"Claims · Eligibility · Rewards · Biometrics · AWS Lambda", metric:"Refined data into Snowflake", body:"Shared downstream processing layer used by all streams — Claims, Eligibility, Rewards, and Biometrics. Applies domain-specific business rules, enrichment, and PHI-safe transformations before committing refined records into Snowflake for accurate per-member reporting." },
  snow:    { title:"Snowflake Data Warehouse",    tag:"Governance · Data Contracts · DDL",        metric:"Single source of truth",          body:"Primary BA for Snowflake — defined table structures, data contracts, and governed dataset exposure across platform UI, MSTR, and Power BI. Full schema governance end-to-end." },
  pbi:     { title:"Power BI",                    tag:"Enterprise Dashboards · HIPAA Reports",    metric:"Executive reporting layer",       body:"Governed Snowflake dataset exposure through Power BI. Built HIPAA-compliant dashboards enabling data-driven decisions for a Fortune-class health insurer." },
  mstr:    { title:"MicroStrategy (MSTR)",        tag:"Platform BI · Report Automation",          metric:"HIPAA-compliant delivery",        body:"Governed dataset exposure through MicroStrategy. Defined report templates and automated scheduled delivery for the healthcare client." },
  tableau: { title:"Tableau",                     tag:"Analytics · Ad Viewership · US Clients",   metric:"75% faster reporting",            body:"Designed Tableau dashboards optimising ad viewership analysis — cutting reporting time 75% and supporting 30% revenue uplift for AdCuratio." },
};

const MDM_SRC = [
  { label:"CLAIMS",     c:CY, cy:42  },
  { label:"WELLNESS",   c:GN, cy:102 },
  { label:"BROKER",     c:AM, cy:162 },
  { label:"REWARDS",    c:PU, cy:222 },
  { label:"BIOMETRICS", c:BL, cy:282 },
];

const TIMELINE = [
  { color:CY, period:"May 2024 – Present", co:"CLOUDANGLES",     role:"Senior Business Analyst", type:"Healthcare · AWS · AI",  headline:"Back-to-back 5★ · 2 promotions in 6 months",     tags:["MDM","Kafka","Airflow","Snowflake","Lambda","HIPAA"] },
  { color:PU, period:"Apr 2022 – May 2024",co:"ALGOWORKS",       role:"Business Analyst",        type:"AI · Enterprise SaaS",   headline:"98% sprint on-time · GPT-4 chatbot shipped",      tags:["GPT-4","Prompt Eng","WMS Migration","Power BI"] },
  { color:AM, period:"Apr 2021 – Apr 2022",co:"ADCURATIO MEDIA", role:"Business Analyst",        type:"Ad Tech · SaaS · US",    headline:"Reporting time −75% · Revenue grew +30%",         tags:["Tableau","Google Data Studio","Segmentation"] },
  { color:GN, period:"May 2019 – Mar 2021",co:"AAVAS FINANCIERS",role:"Business Analyst",        type:"NBFC · Fintech · B2C",   headline:"User adoption +40% · B2C app launched mid-COVID", tags:["Credit Automation","Mobile App","MySQL Dashboards"] },
];

const AI_BARS = [
  { label:"Role-Based Prompt Engineering",   pct:88, color:PU, delay:0    },
  { label:"GPT-4 Chatbot Delivery",          pct:86, color:PU, delay:.07  },
  { label:"Use Case & Training Data Design", pct:80, color:CY, delay:.14  },
  { label:"MCP / API Plugin Integration",    pct:74, color:CY, delay:.21  },
  { label:"Snowflake + AWS Architecture",    pct:88, color:BL, delay:.28  },
  { label:"HIPAA Data Governance",           pct:85, color:AM, delay:.35  },
];

// ── Hooks ────────────────────────────────────────────────────────────────────
function useOnScreen(ref, thr = 0.08) {
  const [on, setOn] = useState(false);
  useEffect(() => {
    const o = new IntersectionObserver(([e]) => { if (e.isIntersecting) setOn(true); }, { threshold: thr });
    if (ref.current) o.observe(ref.current);
    return () => o.disconnect();
  }, []);
  return on;
}

// ── Primitives ───────────────────────────────────────────────────────────────
function Reveal({ children, delay = 0, style = {} }) {
  const r = useRef(); const on = useOnScreen(r);
  return (
    <div ref={r} style={{ opacity:on?1:0, transform:on?"translateY(0)":"translateY(20px)", transition:`opacity .65s ease ${delay}s,transform .65s ease ${delay}s`, ...style }}>
      {children}
    </div>
  );
}

function LiveDot({ color = GN }) {
  return (
    <span style={{ position:"relative", display:"inline-block", width:9, height:9, marginRight:8, verticalAlign:"middle", flexShrink:0 }}>
      <span style={{ position:"absolute", inset:0, borderRadius:"50%", background:color, animation:"ping 2s ease-out infinite", opacity:.5 }} />
      <span style={{ display:"block", width:9, height:9, borderRadius:"50%", background:color }} />
    </span>
  );
}

function Pill({ label, color }) {
  return (
    <span style={{ display:"inline-block", fontSize:11, fontFamily:MONO, padding:"3px 9px", borderRadius:3, margin:"0 5px 6px 0", background:`${color}20`, border:`1px solid ${color}60`, color, letterSpacing:.5, whiteSpace:"nowrap" }}>
      {label}
    </span>
  );
}

function SectionLabel({ text, color = CY }) {
  return (
    <div style={{ display:"flex", alignItems:"center", gap:10, marginBottom:14 }}>
      <div style={{ width:3, height:16, background:color, borderRadius:2, flexShrink:0 }} />
      <span style={{ fontFamily:MONO, fontSize:11, color, letterSpacing:2.5, fontWeight:600 }}>{text}</span>
    </div>
  );
}

function AnimCount({ target, suffix = "", prefix = "", dec = 0 }) {
  const r = useRef(); const on = useOnScreen(r, .15);
  const [v, setV] = useState(0);
  useEffect(() => {
    if (!on) return;
    let i = 0;
    const id = setInterval(() => {
      i++;
      const ease = 1 - Math.pow(1 - i / 60, 3);
      setV(dec ? parseFloat((ease * target).toFixed(dec)) : Math.round(ease * target));
      if (i >= 60) { setV(target); clearInterval(id); }
    }, 25);
    return () => clearInterval(id);
  }, [on]);
  return <span ref={r}>{prefix}{dec ? v.toFixed(dec) : v.toLocaleString()}{suffix}</span>;
}

function SkillBar({ label, pct, color, delay = 0 }) {
  const r = useRef(); const on = useOnScreen(r, .05);
  return (
    <div ref={r} style={{ marginBottom:22 }}>
      <div style={{ display:"flex", justifyContent:"space-between", marginBottom:8, gap:8 }}>
        <span style={{ fontFamily:MONO, fontSize:13, color:BODY, lineHeight:1.4 }}>{label}</span>
        <span style={{ fontFamily:MONO, fontSize:12, color, flexShrink:0, fontWeight:700 }}>{pct}</span>
      </div>
      <div style={{ background:DIM, height:4, borderRadius:2, overflow:"hidden" }}>
        <div style={{ height:"100%", borderRadius:2, background:color, width:on?`${pct}%`:"0%", transition:`width 1.5s cubic-bezier(.22,1,.36,1) ${delay}s`, boxShadow:`0 0 10px ${color}80` }} />
      </div>
    </div>
  );
}

// ── Pipeline SVG ─────────────────────────────────────────────────────────────
function PipelineSVG({ active, onNode }) {
  const isA = id => active === id;
  const tog = id => onNode(id === active ? null : id);
  const dim = id => ({ opacity: active && !isA(id) ? .3 : 1, cursor:"pointer", transition:"opacity .2s" });

  const SRCS = [
    { id:"file",  label:"FILE / SFTP", sub:"S3 · EFT",          cy:53  },
    { id:"api",   label:"REST API",    sub:"Custom Plugins",     cy:107 },
    { id:"db",    label:"DB SOURCE",   sub:"Claims · Wellness",  cy:161 },
    { id:"batch", label:"BATCH / EFT", sub:"Scheduled Files",    cy:215 },
  ];
  const BIS = [
    { id:"pbi",     label:"POWER BI", c:AM, cy:72  },
    { id:"mstr",    label:"MSTR",     c:CY, cy:132 },
    { id:"tableau", label:"TABLEAU",  c:BL, cy:192 },
  ];

  return (
    <svg viewBox="0 0 710 264" style={{ display:"block", width:"100%", height:"auto" }}>
      <defs>
        <filter id="glow" x="-120%" y="-120%" width="340%" height="340%">
          <feGaussianBlur in="SourceGraphic" stdDeviation="3" result="b" />
          <feMerge><feMergeNode in="b" /><feMergeNode in="SourceGraphic" /></feMerge>
        </filter>
      </defs>

      {PIPES.map((p, i) => (
        <path key={i} d={p.d} fill="none" stroke={p.c} strokeWidth={1} strokeDasharray="4 6" opacity={.15} />
      ))}
      {PIPES.map((p, pi) =>
        p.b.map((begin, bi) => (
          <circle key={`${pi}-${bi}`} r={4} fill={p.c} filter="url(#glow)">
            <animateMotion dur={`${p.dur}s`} repeatCount="indefinite" begin={`${begin}s`} path={p.d} />
          </circle>
        ))
      )}

      {/* Sources */}
      {SRCS.map(n => (
        <g key={n.id} onClick={() => tog(n.id)} style={dim(n.id)}>
          <rect x={0} y={n.cy - 20} width={120} height={40} rx={5}
            fill={isA(n.id) ? `${CY}20` : CARD} stroke={isA(n.id) ? CY : BD} strokeWidth={isA(n.id) ? 1.5 : .7} />
          {isA(n.id) && <rect x={0} y={n.cy - 20} width={3} height={40} rx={1} fill={CY} />}
          <text x={62} y={n.cy - 4} textAnchor="middle" dominantBaseline="central"
            fill={isA(n.id) ? TXT : SUB} fontSize={10.5} fontFamily={MONO} fontWeight="500">{n.label}</text>
          <text x={62} y={n.cy + 11} textAnchor="middle" dominantBaseline="central"
            fill={GHOST} fontSize={9} fontFamily={MONO}>{n.sub}</text>
        </g>
      ))}

      {/* Kafka */}
      <g onClick={() => tog("kafka")} style={dim("kafka")}>
        <rect x={152} y={44} width={112} height={52} rx={6}
          fill={isA("kafka") ? `${CY}20` : DIM} stroke={isA("kafka") ? CY : BD} strokeWidth={isA("kafka") ? 1.5 : .7} />
        {isA("kafka") && <rect x={152} y={44} width={3} height={52} rx={1} fill={CY} />}
        <text x={208} y={67} textAnchor="middle" dominantBaseline="central"
          fill={isA("kafka") ? CY : SUB} fontSize={13} fontFamily={MONO} fontWeight="700">KAFKA</text>
        <text x={208} y={84} textAnchor="middle" dominantBaseline="central"
          fill={GHOST} fontSize={9.5} fontFamily={MONO}>Real-time Stream</text>
      </g>

      {/* Airflow */}
      <g onClick={() => tog("airflow")} style={dim("airflow")}>
        <rect x={152} y={164} width={112} height={52} rx={6}
          fill={isA("airflow") ? `${AM}20` : DIM} stroke={isA("airflow") ? AM : BD} strokeWidth={isA("airflow") ? 1.5 : .7} />
        {isA("airflow") && <rect x={152} y={164} width={3} height={52} rx={1} fill={AM} />}
        <text x={208} y={187} textAnchor="middle" dominantBaseline="central"
          fill={isA("airflow") ? AM : SUB} fontSize={13} fontFamily={MONO} fontWeight="700">AIRFLOW</text>
        <text x={208} y={204} textAnchor="middle" dominantBaseline="central"
          fill={GHOST} fontSize={9.5} fontFamily={MONO}>DAG Orchestration</text>
      </g>

      {/* Domain Layer — single shared bucket */}
      <g onClick={() => tog("domain")} style={dim("domain")}>
        <rect x={296} y={84} width={112} height={96} rx={8}
          fill={isA("domain") ? `${GN}20` : DIM} stroke={isA("domain") ? GN : BD} strokeWidth={isA("domain") ? 1.5 : .8} />
        {isA("domain") && <rect x={296} y={84} width={3} height={96} rx={1} fill={GN} />}
        <text x={352} y={119} textAnchor="middle" dominantBaseline="central"
          fill={isA("domain") ? GN : SUB} fontSize={12} fontFamily={MONO} fontWeight="700" letterSpacing={.5}>DOMAIN</text>
        <text x={352} y={135} textAnchor="middle" dominantBaseline="central"
          fill={isA("domain") ? GN : SUB} fontSize={12} fontFamily={MONO} fontWeight="700" letterSpacing={.5}>LAYER</text>
        <text x={352} y={155} textAnchor="middle" dominantBaseline="central"
          fill={GHOST} fontSize={8.5} fontFamily={MONO}>Claims · Eligibility</text>
        <text x={352} y={168} textAnchor="middle" dominantBaseline="central"
          fill={GHOST} fontSize={8.5} fontFamily={MONO}>Rewards · Biometrics</text>
      </g>

      {/* Snowflake */}
      <g onClick={() => tog("snow")} style={dim("snow")}>
        <rect x={438} y={78} width={128} height={108} rx={8}
          fill={isA("snow") ? `${BL}20` : DIM} stroke={isA("snow") ? BL : BD} strokeWidth={isA("snow") ? 1.5 : .8} />
        {isA("snow") && <rect x={438} y={78} width={3} height={108} rx={1} fill={BL} />}
        <text x={502} y={118} textAnchor="middle" dominantBaseline="central"
          fill={isA("snow") ? BL : SUB} fontSize={10.5} fontFamily={MONO} fontWeight="700" letterSpacing={1}>❄ SNOWFLAKE</text>
        <text x={502} y={136} textAnchor="middle" dominantBaseline="central"
          fill={isA("snow") ? TXT : BODY} fontSize={13} fontFamily={MONO} fontWeight="600">Data Warehouse</text>
        <text x={502} y={161} textAnchor="middle" dominantBaseline="central"
          fill={GHOST} fontSize={9} fontFamily={MONO}>Governance · Contracts</text>
      </g>

      {/* BI nodes */}
      {BIS.map(n => (
        <g key={n.id} onClick={() => tog(n.id)} style={dim(n.id)}>
          <rect x={596} y={n.cy - 22} width={114} height={44} rx={5}
            fill={isA(n.id) ? `${n.c}20` : DIM} stroke={isA(n.id) ? n.c : BD} strokeWidth={isA(n.id) ? 1.5 : .7} />
          {isA(n.id) && <rect x={596} y={n.cy - 22} width={3} height={44} rx={1} fill={n.c} />}
          <text x={653} y={n.cy - 5} textAnchor="middle" dominantBaseline="central"
            fill={isA(n.id) ? n.c : SUB} fontSize={12} fontFamily={MONO} fontWeight="700">{n.label}</text>
          <text x={653} y={n.cy + 12} textAnchor="middle" dominantBaseline="central"
            fill={GHOST} fontSize={9} fontFamily={MONO}>
            {n.id === "pbi" ? "Enterprise BI" : n.id === "mstr" ? "MicroStrategy" : "Analytics"}
          </text>
        </g>
      ))}

      {/* Column labels */}
      {[["SOURCES",60],["INGESTION",208],["PROCESSING",352],["SNOWFLAKE",502],["BI LAYER",653]].map(([l, x]) => (
        <text key={l} x={x} y={257} textAnchor="middle"
          fill={GHOST} fontSize={8.5} fontFamily={MONO} letterSpacing={1.5}>{l}</text>
      ))}
    </svg>
  );
}

// ── Pipeline Section ─────────────────────────────────────────────────────────
function PipelineSection() {
  const [active, setActive] = useState(null);
  const [rec, setRec] = useState(2_418_702);
  useEffect(() => {
    const id = setInterval(() => setRec(r => r + Math.floor(Math.random() * 80 + 40)), 900);
    return () => clearInterval(id);
  }, []);
  const detail = active ? DETAIL[active] : null;
  const DC = { kafka:CY,airflow:AM,domain:GN,snow:BL,pbi:AM,mstr:CY,tableau:BL,file:SUB,api:SUB,db:PU,batch:AM };
  const dc = DC[active] ?? CY;

  return (
    <section style={{ paddingBottom:64 }}>
      {/* Stats bar */}
      <div style={{ overflowX:"auto", WebkitOverflowScrolling:"touch", display:"flex", alignItems:"center", gap:24, padding:`12px clamp(16px,4vw,28px)`, borderTop:`1px solid ${BD}`, borderBottom:`1px solid ${BD}`, background:S2, whiteSpace:"nowrap" }}>
        <div style={{ display:"flex", alignItems:"center", gap:4, flexShrink:0 }}>
          <LiveDot color={GN} />
          <span style={{ fontFamily:MONO, fontSize:11, color:GN, letterSpacing:2, fontWeight:600 }}>PIPELINE LIVE</span>
        </div>
        {[
          { l:"RECORDS PROCESSED", v:rec.toLocaleString() },
          { l:"THROUGHPUT",        v:"12.4K / sec" },
          { l:"P99 LATENCY",       v:"< 2 sec" },
          { l:"HIPAA",             v:"✓ COMPLIANT" },
        ].map(s => (
          <div key={s.l} style={{ borderLeft:`1px solid ${BD}`, paddingLeft:20, flexShrink:0 }}>
            <div style={{ fontFamily:MONO, fontSize:9, color:SUB, letterSpacing:1.5, marginBottom:3 }}>{s.l}</div>
            <div style={{ fontFamily:MONO, fontSize:13, color:TXT, fontWeight:600 }}>{s.v}</div>
          </div>
        ))}
      </div>

      <div className="wrap" style={{ padding:`36px clamp(16px,4vw,28px) 0` }}>
        <Reveal>
          <SectionLabel text="ETL · AWS · DUAL-MODE INGESTION" color={CY} />
          <h2 style={{ fontFamily:DISP, fontSize:"clamp(26px,3.5vw,40px)", fontWeight:700, color:TXT, letterSpacing:1, marginBottom:12 }}>
            End-to-End Data Pipeline
          </h2>
          <p style={{ fontFamily:DISP, fontSize:"clamp(14px,1.5vw,16px)", color:BODY, lineHeight:1.8, marginBottom:24, maxWidth:660 }}>
            Kafka streaming and Airflow batch both feed a shared Domain Processing Layer — handling Claims, Eligibility, Rewards, and Biometrics — before refined data lands in Snowflake and flows to Power BI, MSTR, and Tableau.{" "}
            <span style={{ color:CY, fontWeight:600 }}>Click any node to explore.</span>
          </p>
        </Reveal>

        <Reveal delay={.1} style={{ background:S2, border:`1px solid ${BD}`, borderRadius:14, padding:"22px 16px 16px", marginBottom:16, overflowX:"auto", WebkitOverflowScrolling:"touch" }}>
          <div style={{ minWidth:520 }}>
            <PipelineSVG active={active} onNode={setActive} />
          </div>
        </Reveal>

        {/* Detail drawer */}
        <div style={{ background:detail?CARD:DIM, border:`1px solid ${detail?dc+"60":BD}`, borderLeft:`4px solid ${detail?dc:BD}`, borderRadius:10, padding:"20px 22px", minHeight:84, transition:"background .3s,border-color .3s" }}>
          {detail ? (
            <div style={{ display:"grid", gridTemplateColumns:"minmax(0,1fr) auto", gap:18, alignItems:"start" }}>
              <div>
                <div style={{ fontFamily:MONO, fontSize:10, color:dc, letterSpacing:2, marginBottom:8, fontWeight:700 }}>{detail.tag}</div>
                <div style={{ fontFamily:DISP, fontSize:18, fontWeight:700, color:TXT, marginBottom:10 }}>{detail.title}</div>
                <div style={{ fontFamily:DISP, fontSize:14, color:BODY, lineHeight:1.8 }}>{detail.body}</div>
              </div>
              <div style={{ background:`${dc}15`, border:`1px solid ${dc}50`, borderRadius:8, padding:"16px 18px", minWidth:140, textAlign:"center", flexShrink:0 }}>
                <div style={{ fontFamily:MONO, fontSize:9, color:SUB, letterSpacing:1.5, marginBottom:10, fontWeight:600 }}>KEY METRIC</div>
                <div style={{ fontFamily:DISP, fontSize:14, fontWeight:700, color:dc, lineHeight:1.4 }}>{detail.metric}</div>
              </div>
            </div>
          ) : (
            <div style={{ fontFamily:DISP, fontSize:13, color:SUB, textAlign:"center", paddingTop:14 }}>
              ↑ Click any node to see what was built and the outcome
            </div>
          )}
        </div>
      </div>
    </section>
  );
}

// ── MDM Section ──────────────────────────────────────────────────────────────
function MDMSection() {
  return (
    <section className="sec" style={{ background:S1, borderTop:`1px solid ${BD}` }}>
      <div className="wrap">
        <Reveal>
          <SectionLabel text="MDM · IDENTITY RESOLUTION · GOLDEN RECORD" color={PU} />
          <h2 style={{ fontFamily:DISP, fontSize:"clamp(26px,3.5vw,40px)", fontWeight:700, color:TXT, letterSpacing:1, marginBottom:12 }}>
            Healthcare Master Data Management
          </h2>
          <p style={{ fontFamily:DISP, fontSize:"clamp(14px,1.5vw,16px)", color:BODY, lineHeight:1.8, marginBottom:36, maxWidth:660 }}>
            Member identity resolution across five source systems — deterministic and probabilistic matching — unified into a PHI-governed Golden Record. Canonical Master Member ID propagated end-to-end. Zero data loss. HIPAA compliant.
          </p>
        </Reveal>
        <div className="g2">
          <Reveal style={{ background:S2, border:`1px solid ${BD}`, borderRadius:14, padding:"22px 14px" }}>
            <svg viewBox="0 0 490 330" style={{ width:"100%", height:"auto" }}>
              <defs>
                <filter id="mf"><feGaussianBlur in="SourceGraphic" stdDeviation="3" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>
                <filter id="gf2"><feGaussianBlur in="SourceGraphic" stdDeviation="6" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>
              </defs>
              {MDM_SRC.map((src, idx) => {
                const pathD = `M120,${src.cy} C175,${src.cy} 175,170 210,170`;
                return (
                  <g key={src.label}>
                    <rect x={0} y={src.cy-20} width={120} height={40} rx={5} fill={`${src.c}15`} stroke={`${src.c}55`} strokeWidth={.8}/>
                    <text x={60} y={src.cy-4} textAnchor="middle" dominantBaseline="central" fill={src.c} fontSize={11} fontFamily={MONO} fontWeight="700">{src.label}</text>
                    <text x={60} y={src.cy+11} textAnchor="middle" dominantBaseline="central" fill={SUB} fontSize={9} fontFamily={MONO}>Source Record</text>
                    <path d={pathD} fill="none" stroke={src.c} strokeWidth={1} strokeDasharray="4 5" opacity={.18}/>
                    {[0,.72,1.44].map((delay, j) => (
                      <circle key={j} r={3.5} fill={src.c} filter="url(#mf)">
                        <animateMotion dur="2.6s" repeatCount="indefinite" begin={`${delay+idx*0.3}s`} path={pathD}/>
                      </circle>
                    ))}
                  </g>
                );
              })}
              <rect x={210} y={122} width={130} height={96} rx={8} fill={`${PU}15`} stroke={`${PU}70`} strokeWidth={1.5}/>
              <rect x={210} y={122} width={3} height={96} rx={1} fill={PU}/>
              <text x={275} y={153} textAnchor="middle" dominantBaseline="central" fill={PU} fontSize={12} fontFamily={MONO} fontWeight="700" letterSpacing={1}>IDENTITY</text>
              <text x={275} y={168} textAnchor="middle" dominantBaseline="central" fill={PU} fontSize={12} fontFamily={MONO} fontWeight="700" letterSpacing={1}>RESOLUTION</text>
              <text x={275} y={190} textAnchor="middle" dominantBaseline="central" fill={SUB} fontSize={10} fontFamily={MONO}>Deterministic</text>
              <text x={275} y={204} textAnchor="middle" dominantBaseline="central" fill={SUB} fontSize={10} fontFamily={MONO}>Probabilistic</text>
              <path d="M340,170 L368,170" fill="none" stroke={AM} strokeWidth={1.5} strokeDasharray="3 4" opacity={.25}/>
              {[0,.45,.9].map((d, j) => (
                <circle key={j} r={4} fill={AM} filter="url(#mf)">
                  <animateMotion dur="1.2s" repeatCount="indefinite" begin={`${d}s`} path="M340,170 L368,170"/>
                </circle>
              ))}
              <rect x={368} y={140} width={112} height={60} rx={8} fill={`${AM}22`} stroke={AM} strokeWidth={1.5}/>
              <rect x={368} y={140} width={3} height={60} rx={1} fill={AM}/>
              <circle cx={388} cy={170} r={5} fill="none" stroke={AM} strokeWidth={1.5} opacity={.7}/>
              <circle cx={388} cy={170} r={2.5} fill={AM} filter="url(#gf2)"/>
              <text x={436} y={163} textAnchor="middle" dominantBaseline="central" fill={AM} fontSize={13} fontFamily={MONO} fontWeight="700">GOLDEN</text>
              <text x={436} y={180} textAnchor="middle" dominantBaseline="central" fill={AM} fontSize={13} fontFamily={MONO} fontWeight="700">RECORD</text>
              <text x={424} y={222} textAnchor="middle" fill={SUB} fontSize={9.5} fontFamily={MONO}>canonical_master_id</text>
              <text x={424} y={237} textAnchor="middle" fill={GHOST} fontSize={9} fontFamily={MONO}>propagated end-to-end</text>
            </svg>
          </Reveal>
          <div style={{ display:"flex", flexDirection:"column", gap:14 }}>
            <Reveal delay={.1} style={{ background:`${AM}15`, border:`1px solid ${AM}55`, borderRadius:12, padding:"20px 22px" }}>
              <div style={{ fontFamily:MONO, fontSize:10, color:AM, letterSpacing:2, marginBottom:10, fontWeight:700 }}>OUTPUT</div>
              <div style={{ fontFamily:DISP, fontSize:22, fontWeight:700, color:TXT, marginBottom:10 }}>Master Member ID</div>
              <div style={{ fontFamily:DISP, fontSize:14, color:BODY, lineHeight:1.8 }}>Canonical identifier propagated across all downstream products — claims, wellness, reporting, analytics.</div>
            </Reveal>
            {[
              { label:"DETERMINISTIC",    desc:"SSN fragment · DOB · Member ID",                    c:CY },
              { label:"PROBABILISTIC",    desc:"Weighted name · Address · Demographic scoring",      c:PU },
              { label:"PHI GOVERNANCE",   desc:"HIPAA · Audit trails · Access tiers · Zero loss",   c:RD },
              { label:"5 SOURCE SYSTEMS", desc:"Claims · Wellness · Broker · Rewards · Biometrics", c:GN },
            ].map((item, i) => (
              <Reveal key={item.label} delay={.12+i*.08} style={{ background:CARD, borderLeft:`4px solid ${item.c}`, border:`1px solid ${item.c}30`, borderRadius:8, padding:"14px 18px" }}>
                <div style={{ fontFamily:MONO, fontSize:10, color:item.c, letterSpacing:2, marginBottom:7, fontWeight:700 }}>{item.label}</div>
                <div style={{ fontFamily:DISP, fontSize:14, color:BODY, lineHeight:1.7 }}>{item.desc}</div>
              </Reveal>
            ))}
          </div>
        </div>
      </div>
    </section>
  );
}

// ── KPI Section ──────────────────────────────────────────────────────────────
function KPISection() {
  const KPIS = [
    { l:"PIPELINE UPTIME",  v:99.2, suf:"%",   dec:1, c:CY },
    { l:"MDM MATCH RATE",   v:94.7, suf:"%",   dec:1, c:AM },
    { l:"PROCESSING SPEED", v:50,   suf:"% ↓", dec:0, c:GN },
    { l:"DPIs RESOLVED",    v:79,   suf:"",    dec:0, c:PU },
    { l:"REPORTING Time SPEED", v:75, suf:"% ↑", dec: 0, c:BL},
    { l:"SPRINT ON-TIME",   v:98,   suf:"%",   dec:0, c:CY },
  ];
  return (
    <section className="sec" style={{ borderTop:`1px solid ${BD}` }}>
      <div className="wrap">
        <Reveal>
          <SectionLabel text="IMPACT METRICS" color={GN} />
          <h2 style={{ fontFamily:DISP, fontSize:"clamp(26px,3.5vw,40px)", fontWeight:700, color:TXT, letterSpacing:1, marginBottom:36 }}>
            Numbers That Mattered
          </h2>
        </Reveal>
        <div className="gkpi">
          {KPIS.map((k, i) => (
            <Reveal key={k.l} delay={i*.055} style={{ background:S2, borderTop:`3px solid ${k.c}`, border:`1px solid ${k.c}30`, borderRadius:10, padding:"22px 18px" }}>
              <div style={{ fontFamily:MONO, fontSize:10, color:SUB, letterSpacing:1.5, marginBottom:14, lineHeight:1.5 }}>{k.l}</div>
              <div style={{ fontFamily:MONO, fontSize:"clamp(28px,3vw,40px)", fontWeight:600, color:k.c, lineHeight:1 }}>
                <AnimCount target={k.v} suffix={k.suf} dec={k.dec} />
              </div>
            </Reveal>
          ))}
        </div>
      </div>
    </section>
  );
}

// ── AI Section ───────────────────────────────────────────────────────────────
function AISection() {
  return (
    <section className="sec" style={{ background:S1, borderTop:`1px solid ${BD}` }}>
      <div className="wrap">
        <Reveal>
          <SectionLabel text="AI KNOWLEDGE · TECHNICAL DEPTH" color={PU} />
          <h2 style={{ fontFamily:DISP, fontSize:"clamp(26px,3.5vw,40px)", fontWeight:700, color:TXT, letterSpacing:1, marginBottom:36 }}>
            AI & Technical Expertise
          </h2>
        </Reveal>
        <div className="g2eq">
          <div>
            {AI_BARS.map(b => <SkillBar key={b.label} label={b.label} pct={b.pct} color={b.color} delay={b.delay} />)}
          </div>
          <div style={{ display:"flex", flexDirection:"column", gap:16 }}>
            {[
              { tag:"GPT-4 CHATBOT DELIVERY",      c:PU, body:"Led BA for a GPT-4 sales enablement chatbot — role-based prompt engineering per persona, training from past delivery data. Enabled pitch deck and proposal generation at scale." },
              { tag:"PROBABILISTIC MDM MATCHING",   c:CY, body:"Integrated AI-driven probabilistic member matching into healthcare MDM — weighted scoring across name, address, and demographics for intelligent deduplication at enterprise scale." },
              { tag:"MCP · API PLUGIN INTEGRATION", c:GN, body:"Configured MCP server integrations and custom API plugins for direct on-schedule client integration. REST payload contracts documented and validated end-to-end with engineering." },
            ].map((item, i) => (
              <Reveal key={item.tag} delay={i*.09} style={{ background:CARD, borderLeft:`4px solid ${item.c}`, border:`1px solid ${item.c}30`, borderRadius:8, padding:"18px 20px" }}>
                <div style={{ fontFamily:MONO, fontSize:10, color:item.c, letterSpacing:2, marginBottom:10, fontWeight:700 }}>{item.tag}</div>
                <div style={{ fontFamily:DISP, fontSize:14, color:BODY, lineHeight:1.8 }}>{item.body}</div>
              </Reveal>
            ))}
          </div>
        </div>
      </div>
    </section>
  );
}

// ── Timeline ─────────────────────────────────────────────────────────────────
function TimelineSection() {
  return (
    <section className="sec" style={{ borderTop:`1px solid ${BD}` }}>
      <div className="wrap" style={{ maxWidth:760 }}>
        <Reveal>
          <SectionLabel text="CAREER TIMELINE · 2019 → 2025" color={CY} />
          <h2 style={{ fontFamily:DISP, fontSize:"clamp(26px,3.5vw,40px)", fontWeight:700, color:TXT, letterSpacing:1, marginBottom:44 }}>
            6+ Years · 4 Companies
          </h2>
        </Reveal>
        <div style={{ position:"relative" }}>
          <div style={{ position:"absolute", left:22, top:6, bottom:6, width:1, background:`linear-gradient(${BD},${DIM},transparent)` }} />
          {TIMELINE.map((t, i) => (
            <Reveal key={t.co} delay={i*.09} style={{ display:"flex", gap:22, marginBottom:24 }}>
              <div style={{ flexShrink:0, width:16, height:16, borderRadius:"50%", marginTop:10, marginLeft:15, background:t.color, boxShadow:`0 0 14px ${t.color}90`, position:"relative", zIndex:1 }} />
              <div style={{ flex:1, minWidth:0, background:S2, borderLeft:`4px solid ${t.color}`, border:`1px solid ${t.color}25`, borderRadius:10, padding:"18px 20px" }}>
                <div style={{ display:"flex", justifyContent:"space-between", alignItems:"flex-start", gap:8, flexWrap:"wrap", marginBottom:6 }}>
                  <div style={{ fontFamily:DISP, fontSize:18, fontWeight:700, color:TXT, letterSpacing:1 }}>{t.co}</div>
                  <div style={{ fontFamily:MONO, fontSize:11, color:SUB, flexShrink:0 }}>{t.period}</div>
                </div>
                <div style={{ fontFamily:MONO, fontSize:11, color:t.color, marginBottom:8, letterSpacing:1, fontWeight:600 }}>{t.role} · {t.type}</div>
                <div style={{ fontFamily:DISP, fontSize:14, color:BODY, marginBottom:14, lineHeight:1.6 }}>{t.headline}</div>
                <div style={{ display:"flex", flexWrap:"wrap" }}>{t.tags.map(tag => <Pill key={tag} label={tag} color={t.color} />)}</div>
              </div>
            </Reveal>
          ))}
        </div>
      </div>
    </section>
  );
}

// ── CTA ──────────────────────────────────────────────────────────────────────
function CTASection() {
  return (
    <section className="sec" style={{ textAlign:"center", borderTop:`1px solid ${BD}`, background:S1 }}>
      <div style={{ maxWidth:540, margin:"0 auto" }}>
        <div style={{ fontFamily:MONO, fontSize:11, color:SUB, letterSpacing:3, marginBottom:20, fontWeight:600 }}>OPEN TO OPPORTUNITIES</div>
        <h2 style={{ fontFamily:DISP, fontSize:"clamp(32px,5vw,58px)", fontWeight:700, color:TXT, letterSpacing:2, lineHeight:1.1, marginBottom:18 }}>
          Let's build<br /><span style={{ color:CY }}>something real.</span>
        </h2>
        <p style={{ fontFamily:DISP, fontSize:"clamp(14px,1.5vw,16px)", color:BODY, lineHeight:1.9, marginBottom:40 }}>
          Healthcare data · Enterprise ETL · AI product delivery.<br />
          If you're solving hard data problems — let's connect.
        </p>
        <div style={{ display:"flex", gap:14, justifyContent:"center", flexWrap:"wrap" }}>
          <a href="https://linkedin.com/in/aman-sharma-a32577162" target="_blank" rel="noopener noreferrer"
            style={{ display:"inline-block", background:"#0a66c2", color:"#fff", padding:"14px 32px", borderRadius:5, textDecoration:"none", fontFamily:DISP, fontWeight:700, fontSize:15, letterSpacing:2 }}>
            LinkedIn ↗
          </a>
          <a href="mailto:amansharma03feb@gmail.com"
            style={{ display:"inline-block", border:`1px solid ${BD}`, color:BODY, padding:"14px 26px", borderRadius:5, textDecoration:"none", fontFamily:DISP, fontSize:14, letterSpacing:1 }}>
            amansharma03feb@gmail.com
          </a>
        </div>
        <div style={{ fontFamily:MONO, fontSize:10, color:GHOST, marginTop:52, letterSpacing:2 }}>
          DESIGNED & BUILT BY AI · AMAN SHARMA © 2019
        </div>
      </div>
    </section>
  );
}

// ── Nav ──────────────────────────────────────────────────────────────────────
function Nav() {
  const [scrolled, setScrolled] = useState(false);
  useEffect(() => {
    const fn = () => setScrolled(window.scrollY > 40);
    window.addEventListener("scroll", fn, { passive:true });
    return () => window.removeEventListener("scroll", fn);
  }, []);
  return (
    <nav style={{ position:"sticky", top:0, zIndex:100, background:scrolled?`${BG}f8`:BG, backdropFilter:scrolled?"blur(16px)":"none", borderBottom:`1px solid ${scrolled?BD:"transparent"}`, padding:`0 clamp(16px,4vw,28px)`, display:"flex", alignItems:"center", height:56, transition:"all .3s" }}>
      <div style={{ fontFamily:MONO, fontSize:13, color:CY, letterSpacing:2, flex:1, overflow:"hidden", textOverflow:"ellipsis", whiteSpace:"nowrap", fontWeight:600 }}>
        aman_sharma<span style={{ color:SUB }}>.sql</span>
      </div>
      <div style={{ display:"flex", alignItems:"center", gap:7, flexShrink:0 }}>
        <LiveDot color={GN} />
        <span style={{ fontFamily:MONO, fontSize:11, color:GN, letterSpacing:1.5, whiteSpace:"nowrap", fontWeight:600 }}>PIPELINE LIVE</span>
      </div>
    </nav>
  );
}

// ── Hero ─────────────────────────────────────────────────────────────────────
function Hero() {
  const [line, setLine] = useState(0);
  const LINES = [
    "SELECT * FROM career WHERE years_exp >= 6",
    "→ 4 companies · Healthcare · AI · Fintech · AdTech",
    "→ MDM + Kafka + Snowflake + Power BI delivered",
    "→ HIPAA: ✓  5★ rating: ✓ × 2  Promoted: ✓ × 2",
    "→ pipeline_status = 'OPERATIONAL' ■",
  ];
  useEffect(() => {
    let i = 0;
    const id = setInterval(() => { if (i < LINES.length - 1) { i++; setLine(i); } else clearInterval(id); }, 720);
    return () => clearInterval(id);
  }, []);

  return (
    <div style={{ padding:`52px clamp(16px,4vw,28px) 44px`, maxWidth:1000, margin:"0 auto" }}>
      <div style={{ display:"flex", alignItems:"center", gap:8, marginBottom:30 }}>
        <div style={{ width:4, height:4, borderRadius:"50%", background:CY }} />
        <span style={{ fontFamily:MONO, fontSize:11, color:SUB, letterSpacing:3, fontWeight:500 }}>CLOUDANGLES · NOIDA · INDIA</span>
      </div>
      <div style={{ fontFamily:DISP, fontWeight:700, fontSize:"clamp(52px,9vw,108px)", letterSpacing:2, lineHeight:.9, marginBottom:22 }}>
        <div style={{ color:TXT }}>AMAN</div>
        <div style={{ color:CY }}>SHARMA</div>
      </div>
      <div style={{ fontFamily:MONO, fontSize:"clamp(11px,1.6vw,13px)", color:SUB, letterSpacing:2.5, marginBottom:32, fontWeight:500 }}>
        SR. BUSINESS ANALYST · AI & DATA PLATFORMS · HEALTHCARE MDM
      </div>
      {/* Terminal block */}
      <div style={{ background:S2, border:`1px solid ${BD}`, borderRadius:10, padding:"18px 20px", marginBottom:36, maxWidth:600, overflowX:"auto", WebkitOverflowScrolling:"touch" }}>
        <div style={{ display:"flex", gap:8, marginBottom:14 }}>
          {[RD, AM, GN].map((c, i) => <div key={i} style={{ width:11, height:11, borderRadius:"50%", background:c, opacity:.9, flexShrink:0 }} />)}
        </div>
        {LINES.slice(0, line + 1).map((l, i) => (
          <div key={i} style={{ fontFamily:MONO, fontSize:"clamp(11px,1.6vw,13px)", lineHeight:2, color:i===0?CY:GN, whiteSpace:"nowrap", fontWeight:i===0?700:400 }}>
            {l}{i === line && <span style={{ animation:"blink .8s step-end infinite" }}>▌</span>}
          </div>
        ))}
      </div>
      <div style={{ display:"flex", gap:10, flexWrap:"wrap" }}>
        {[["CSPO CERTIFIED",PU],["MBA 2023–2025",CY],["6+ YEARS",GN],["HIPAA COMPLIANT",RD]].map(([l, c]) => (
          <div key={l} style={{ fontFamily:MONO, fontSize:"clamp(10px,1.5vw,12px)", color:c, letterSpacing:1, padding:"7px 14px", borderRadius:4, background:`${c}15`, border:`1px solid ${c}55`, whiteSpace:"nowrap", fontWeight:600 }}>{l}</div>
        ))}
      </div>
    </div>
  );
}

// ── Root ─────────────────────────────────────────────────────────────────────
export default function Portfolio() {
  return (
    <div style={{ background:BG, minHeight:"100vh", color:TXT }}>
      <style>{CSS}</style>
      <Nav />
      <Hero />
      <PipelineSection />
      <MDMSection />
      <KPISection />
      <AISection />
      <TimelineSection />
      <CTASection />
    </div>
  );
}
