import * as THREE from "three";

/* Returns null where WebGL is unavailable, so the page works without the canvas. */
export function createRenderer(container: HTMLElement, options: THREE.WebGLRendererParameters) {
  try {
    const renderer = new THREE.WebGLRenderer({ antialias: false, powerPreference: "low-power", ...options });
    renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 1.25));
    renderer.setSize(container.clientWidth, container.clientHeight);
    container.appendChild(renderer.domElement);
    return renderer;
  } catch {
    return null;
  }
}

/* Calls draw(seconds since the last frame) on every frame while the container is
   on screen, or once per appearance if animated is false. */
export function runWhileVisible(container: HTMLElement, animated: boolean, draw: (delta: number) => void) {
  let frame = 0;
  let last = 0;
  const tick = (now: number) => {
    draw(last ? Math.min((now - last) / 1000, 0.1) : 0);
    last = now;
    frame = animated ? requestAnimationFrame(tick) : 0;
  };
  const observer = new IntersectionObserver(
    ([entry]) => {
      cancelAnimationFrame(frame);
      frame = 0;
      last = 0;
      if (entry.isIntersecting) frame = requestAnimationFrame(tick);
    },
    { threshold: 0.02 }
  );
  observer.observe(container);
  return () => {
    observer.disconnect();
    cancelAnimationFrame(frame);
  };
}

export function disposeScene(scene: THREE.Scene, renderer: THREE.WebGLRenderer) {
  scene.traverse((object) => {
    const { geometry, material } = object as Partial<THREE.Mesh>;
    geometry?.dispose();
    for (const m of Array.isArray(material) ? material : [material]) m?.dispose();
  });
  renderer.dispose();
  renderer.domElement.remove();
}
