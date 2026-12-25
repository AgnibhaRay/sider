/* The cut paper: the folding sheets from the landing page (../strata.html), which
   can open around a title, and wipes in which sheets of one colour slide over the
   scene below. Transparent where no sheet has arrived yet. */
(() => {
  const gl = document.getElementById("paper").getContext("webgl2", { preserveDrawingBuffer: true, antialias: false, alpha: true, premultipliedAlpha: true });
  const hex = (c) => `hex(0x${c.slice(1)})`;
  const FS = `#version 300 es
precision highp float; out vec4 o;
uniform float T;      // phase of the folding
uniform float open;   // size of the clearing in the middle
uniform float rise;   // progress of the wipe, 0 to 1
uniform float drift;  // seconds, for the edges of the sheets
uniform float dir;    // 0 rises from below, 1 comes from the right
uniform int n;        // sheets in the wipe
uniform vec4 sheet[4];// colours; alpha 0 means the folding sheets themselves
const vec2 R=vec2(${W}.,${H}.); const float U=1080.; const float TAU=6.2831853;
vec2 h(vec2 p){p=vec2(dot(p,vec2(127.1,311.7)),dot(p,vec2(269.5,183.3)));return -1.+2.*fract(sin(p)*43758.5453);}
float ns(vec2 p){vec2 i=floor(p),f=fract(p),u=f*f*f*(f*(f*6.-15.)+10.);
 return mix(mix(dot(h(i),f),dot(h(i+vec2(1,0)),f-vec2(1,0)),u.x),mix(dot(h(i+vec2(0,1)),f-vec2(0,1)),dot(h(i+vec2(1,1)),f-vec2(1,1)),u.x),u.y);}
vec2 c(float ph,float r,float k){float a=T*TAU*k+ph;return r*vec2(cos(a),sin(a));}
float clearing(vec2 p){ if(open<=0.) return 0.; float d=length(p/vec2(${TALL ? "1.02,.74" : "1.42,.60"}))/open+.22*ns(p*1.3+c(0.,.3,1.)); return 1.-smoothstep(.95,1.75,d);}
float field(vec2 p){
 vec2 q=vec2(ns(p*.62+c(0.,.34,1.)),ns(p*.62+vec2(5.2,1.3)+c(2.1,.34,-1.)));
 vec2 r=vec2(ns(p*.95+2.1*q+vec2(1.7,9.2)+c(4.,.26,1.)),ns(p*.95+2.1*q+vec2(8.3,2.8)+c(1.,.26,-1.)));
 float f=ns(p*.55+1.9*r+c(3.,.2,1.))+.34*p.y*.55+.16*r.x;
 return mix(f,-.05,clearing(p));}
vec3 hex(int x){return vec3(float((x>>16)&255),float((x>>8)&255),float(x&255))/255.;}
vec3 pal(int i){
 ${["pine", "moss", "sage", "ivory", "sand", "clay", "rust"].map((name, i) => `if(i==${i})return ${hex(COLOR[name])};`).join(" ")} return ${hex(COLOR.pine)};}
const float E[7]=float[7](-.40,-.27,-.13,.035,.125,.27,.40);
vec3 strata(vec2 px){
 vec2 p=(px-.5*R)/U*2.15; float f=field(p);
 float e=.004; vec2 g=vec2(field(p+vec2(e,0))-f,field(p+vec2(0,e))-f)/e; float gr=max(length(g),.06);
 float w=2.15/U; int k=0; for(int i=0;i<7;i++) if(f>E[i]) k=i+1;
 vec3 col=pal(k);
 vec2 ld=normalize(vec2(-.5,.85)); float fs=field(p+ld*.050);
 for(int i=0;i<7;i++){ if(f<=E[i]){ float d=(E[i]-f)/gr; float s=smoothstep(.10,0.,d)*smoothstep(-.035,.06,fs-f+.012); col*=1.-.26*s; break; } }
 if(k==3){ float v=f*46.; float d=abs(fract(v)-.5)/(46.*gr); float m=smoothstep(E[2]+.012,E[2]+.03,f)*smoothstep(E[3]-.008,E[3]-.03,f)*(1.-smoothstep(.05,.45,clearing(p))); col=mix(col,${hex(COLOR.slate)},(1.-smoothstep(w*.55,w*1.5,d))*.62*m);}
 if(k==1){ vec2 u=mat2(.866,-.5,.5,.866)*p*17.; u+=c(0.,.35,1.); vec2 d=fract(u)-.5; float s=.10+.10*smoothstep(E[0],E[1],f); col=mix(col,${hex(COLOR.ivory)},(1.-smoothstep(s-w*9.,s+w*9.,length(d)))*.85);}
 if(k==6){ float d=abs(fract((p.x*.6+p.y)*13.)-.5)/13.; col=mix(col,${hex(COLOR.sand)},(1.-smoothstep(w*.5,w*1.4,d))*.55);}
 return col;}
float edge(int i,float x){ float s=float(i)*7.3;
 return -.34+rise*(1.68+.17*float(n-1))-.17*float(i)+${TALL ? ".09" : ".16"}*ns(vec2(x*1.5+s,drift*.22+s))+${TALL ? ".03" : ".05"}*ns(vec2(x*4.1-s,drift*.3+s));}
vec4 shade(vec2 px){
 if(n==0) return vec4(strata(px),1.);
 float along=px.x/U,up=px.y/R.y,span=R.y/U; if(dir>.5){along=px.y/U; up=(R.x-px.x)/R.x; span=R.x/U;}
 vec4 col=vec4(0.); int top=-1;
 for(int i=0;i<n;i++) if(up<edge(i,along)) top=i;
 if(top>=0){ vec4 s=sheet[top]; col=vec4(s.a>.5?s.rgb:strata(px),1.); }
 if(top<n-1){ float d=(up-edge(top+1,along))*span; float s=.30*smoothstep(.055,0.,d); col=vec4(col.rgb*(1.-s),col.a+(1.-col.a)*s); }
 return col;}
void main(){ vec4 s=vec4(0.); for(int i=0;i<2;i++)for(int j=0;j<2;j++) s+=shade(gl_FragCoord.xy+vec2(float(i),float(j))*.5-.25); o=s/4.;}`;
  const compile = (type, source) => {
    const s = gl.createShader(type);
    gl.shaderSource(s, source);
    gl.compileShader(s);
    if (!gl.getShaderParameter(s, gl.COMPILE_STATUS)) throw new Error(gl.getShaderInfoLog(s));
    return s;
  };
  const p = gl.createProgram();
  gl.attachShader(p, compile(gl.VERTEX_SHADER, `#version 300 es
void main(){vec2 v=vec2((gl_VertexID<<1)&2,gl_VertexID&2);gl_Position=vec4(v*2.-1.,0,1);}`));
  gl.attachShader(p, compile(gl.FRAGMENT_SHADER, FS));
  gl.linkProgram(p);
  gl.useProgram(p);
  const u = (name) => gl.getUniformLocation(p, name);
  const at = { T: u("T"), open: u("open"), rise: u("rise"), drift: u("drift"), dir: u("dir"), n: u("n"), sheet: u("sheet") };
  const rgba = (c) => (c === "strata" ? [0, 0, 0, 0] : [1, 3, 5].map((i) => parseInt(c.slice(i, i + 2), 16) / 255).concat(1));

  /* sheets: colours from the first to arrive to the last, or none for the full picture. */
  window.paper = ({ phase = 0, open = 0, rise = 1, drift = 0, side = false, sheets = [] }) => {
    gl.clearColor(0, 0, 0, 0);
    gl.clear(gl.COLOR_BUFFER_BIT);
    gl.uniform1f(at.T, phase);
    gl.uniform1f(at.open, open);
    gl.uniform1f(at.rise, rise);
    gl.uniform1f(at.drift, drift);
    gl.uniform1f(at.dir, side ? 1 : 0);
    gl.uniform1i(at.n, sheets.length);
    if (sheets.length) gl.uniform4fv(at.sheet, new Float32Array([...sheets, ...Array(4 - sheets.length).fill("#000000")].flatMap(rgba)));
    gl.drawArrays(gl.TRIANGLES, 0, 3);
  };
})();
