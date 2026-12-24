"use client";

import React, { useEffect, useRef } from "react";
import * as THREE from "three";
import { ARCHITECTURE_NODES, type FlowType } from "@/data/architecture-nodes";
import { prefersReducedMotion } from "@/lib/motion";
import { createRenderer, disposeScene, runWhileVisible } from "@/lib/webgl";

interface ArchitectureSceneProps {
  flow: FlowType;
  orbiting: boolean;
  selectedId: string;
  onSelect: (id: string) => void;
  onDrag: () => void;
}

/* The 3D diagram. Labels are positioned directly on their elements, because
   moving them through React state would re-render the page on every frame. */
export function ArchitectureScene({ flow, orbiting, selectedId, onSelect, onDrag }: ArchitectureSceneProps) {
  const containerRef = useRef<HTMLDivElement>(null);
  const labelRefs = useRef<Record<string, HTMLButtonElement | null>>({});
  const latest = useRef({ flow, orbiting, onSelect, onDrag });
  useEffect(() => {
    latest.current = { flow, orbiting, onSelect, onDrag };
  });

  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;
    const renderer = createRenderer(container, { alpha: false });
    if (!renderer) return;
    renderer.setClearColor(0x09090b, 1);
    renderer.toneMapping = THREE.ACESFilmicToneMapping;
    renderer.toneMappingExposure = 1.1;

    const scene = new THREE.Scene();
    scene.fog = new THREE.FogExp2(0x09090b, 0.025);
    let width = container.clientWidth;
    let height = container.clientHeight;
    const camera = new THREE.PerspectiveCamera(42, width / height, 0.1, 1000);

    // High-Tech Architectural Floor Grid & Coordinate Rings
    const gridHelper = new THREE.GridHelper(32, 32, 0x27273a, 0x14141e);
    gridHelper.position.y = -3.5;
    scene.add(gridHelper);

    // Concentric Radar Coordinate Circles on floor
    [6, 12, 18].forEach((radius) => {
      const ringGeom = new THREE.RingGeometry(radius - 0.03, radius + 0.03, 64);
      const ringMat = new THREE.MeshBasicMaterial({
        color: 0x1e1e2d,
        side: THREE.DoubleSide,
        transparent: true,
        opacity: 0.6
      });
      const ringMesh = new THREE.Mesh(ringGeom, ringMat);
      ringMesh.rotation.x = Math.PI / 2;
      ringMesh.position.y = -3.49;
      scene.add(ringMesh);
    });

    // Atmospheric & Architectural Lighting
    const ambientLight = new THREE.AmbientLight(0xffffff, 0.7);
    scene.add(ambientLight);

    const mainLight = new THREE.DirectionalLight(0xffffff, 1.4);
    mainLight.position.set(12, 22, 16);
    scene.add(mainLight);

    const blueBacklight = new THREE.DirectionalLight(0x38bdf8, 0.8);
    blueBacklight.position.set(-16, 12, -14);
    scene.add(blueBacklight);

    const goldFill = new THREE.PointLight(0xf59e0b, 1.8, 25);
    goldFill.position.set(0, 4, 0);
    scene.add(goldFill);

    // 3D Architectural Component Assemblies
    const interactiveMeshes: THREE.Object3D[] = [];
    const nodeGroups: Record<string, THREE.Group> = {};

    // Helper: Create glassmorphic obsidian box with glowing neon edges
    const createObsidianNode = (
      w: number,
      h: number,
      d: number,
      neonHex: number,
      nodeId: string,
      opacity = 0.85
    ) => {
      const group = new THREE.Group();
      const geom = new THREE.BoxGeometry(w, h, d);

      // Glass core
      const mat = new THREE.MeshStandardMaterial({
        color: 0x121218,
        roughness: 0.15,
        metalness: 0.3,
        transparent: true,
        opacity,
      });
      const mesh = new THREE.Mesh(geom, mat);
      mesh.userData = { nodeId };
      group.add(mesh);
      interactiveMeshes.push(mesh);

      // Glowing Wireframe Edges
      const edges = new THREE.EdgesGeometry(geom);
      const edgeMat = new THREE.LineBasicMaterial({
        color: neonHex,
        linewidth: 2,
        transparent: true,
        opacity: 0.95
      });
      const edgeLine = new THREE.LineSegments(edges, edgeMat);
      group.add(edgeLine);

      // Bottom glowing platform glow ring
      const platGeom = new THREE.PlaneGeometry(w * 1.3, d * 1.3);
      const platMat = new THREE.MeshBasicMaterial({
        color: neonHex,
        transparent: true,
        opacity: 0.12,
        side: THREE.DoubleSide
      });
      const platMesh = new THREE.Mesh(platGeom, platMat);
      platMesh.rotation.x = Math.PI / 2;
      platMesh.position.y = -h / 2 - 0.05;
      group.add(platMesh);

      return { group, mesh, edgeLine };
    };

    // 1. Client Gateway (01)
    const clientNode = createObsidianNode(2.2, 2.2, 2.2, 0x38bdf8, "client");
    clientNode.group.position.set(-7, 1.8, 0);
    scene.add(clientNode.group);
    nodeGroups["client"] = clientNode.group;

    // Glowing core crystal inside client
    const clientCore = new THREE.Mesh(
      new THREE.OctahedronGeometry(0.7, 0),
      new THREE.MeshStandardMaterial({
        color: 0x38bdf8,
        emissive: 0x38bdf8,
        emissiveIntensity: 0.8,
        roughness: 0.2
      })
    );
    clientNode.group.add(clientCore);

    // 2. WAL Log Cylinder (02)
    const walGroup = new THREE.Group();
    walGroup.position.set(-2.5, 3.8, -3.5);
    {
      const cylGeom = new THREE.CylinderGeometry(1.3, 1.3, 3.2, 32);
      const cylMat = new THREE.MeshStandardMaterial({
        color: 0x16120e,
        roughness: 0.2,
        metalness: 0.3,
        transparent: true,
        opacity: 0.85,
      });
      const cylMesh = new THREE.Mesh(cylGeom, cylMat);
      cylMesh.userData = { nodeId: "wal" };
      walGroup.add(cylMesh);
      interactiveMeshes.push(cylMesh);

      const cylEdges = new THREE.EdgesGeometry(cylGeom);
      const cylLines = new THREE.LineSegments(
        cylEdges,
        new THREE.LineBasicMaterial({ color: 0xf59e0b, transparent: true, opacity: 0.95 })
      );
      walGroup.add(cylLines);

      // Rotating Amber Record Rings
      for (let i = -1.1; i <= 1.1; i += 0.55) {
        const ring = new THREE.Mesh(
          new THREE.TorusGeometry(1.32, 0.03, 8, 32),
          new THREE.MeshBasicMaterial({ color: 0xf59e0b })
        );
        ring.rotation.x = Math.PI / 2;
        ring.position.y = i;
        walGroup.add(ring);
      }
    }
    scene.add(walGroup);
    nodeGroups["wal"] = walGroup;

    // 3. SkipList MemTable (03) - 3 Stepped Holographic Emerald Slabs
    const memtableGroup = new THREE.Group();
    memtableGroup.position.set(0, 2.2, 1.2);
    {
      const sizes = [4.2, 3.1, 2.0];
      const yPos = [-0.65, 0.15, 0.95];

      sizes.forEach((s, idx) => {
        const { group: slab } = createObsidianNode(s, 0.3, s, 0x10b981, "memtable", 0.75);
        slab.position.y = yPos[idx];
        memtableGroup.add(slab);
      });

      // SkipList Vertical Pointer Pillars
      [-0.9, 0.9].forEach((px) => {
        [-0.9, 0.9].forEach((pz) => {
          const pillar = new THREE.Mesh(
            new THREE.CylinderGeometry(0.04, 0.04, 1.8, 12),
            new THREE.MeshBasicMaterial({ color: 0x10b981, transparent: true, opacity: 0.8 })
          );
          pillar.position.set(px, 0.15, pz);
          memtableGroup.add(pillar);
        });
      });
    }
    scene.add(memtableGroup);
    nodeGroups["memtable"] = memtableGroup;

    // 4. Bloom Filter Matrix (04) - Luminous BitSet Grid
    const bloomGroup = new THREE.Group();
    bloomGroup.position.set(4.2, 0.8, -3.2);
    {
      const { group: base } = createObsidianNode(3.6, 0.25, 3.6, 0x06b6d4, "bloom", 0.95);
      bloomGroup.add(base);

      // Embedded 5x5 Glowing Cyan Bit Matrix
      for (let x = -1.4; x <= 1.4; x += 0.7) {
        for (let z = -1.4; z <= 1.4; z += 0.7) {
          const isLit = (Math.abs(x * 10) + Math.abs(z * 10)) % 3 !== 0;
          const bitMesh = new THREE.Mesh(
            new THREE.BoxGeometry(0.2, 0.35, 0.2),
            new THREE.MeshStandardMaterial({
              color: isLit ? 0x06b6d4 : 0x1f2937,
              emissive: isLit ? 0x06b6d4 : 0x000000,
              emissiveIntensity: isLit ? 0.9 : 0
            })
          );
          bitMesh.position.set(x, 0.18, z);
          bitMesh.userData = { nodeId: "bloom" };
          bloomGroup.add(bitMesh);
          interactiveMeshes.push(bitMesh);
        }
      }
    }
    scene.add(bloomGroup);
    nodeGroups["bloom"] = bloomGroup;

    // 5. SSTables Monoliths (05) - Stacked Obsidian/Titanium Storage Tablets
    const sstableGroup = new THREE.Group();
    sstableGroup.position.set(6.5, -1.2, 2);
    {
      for (let i = 0; i < 3; i++) {
        const { group: tab } = createObsidianNode(3.5, 0.75, 3.5, 0xa855f7, "sstable", 0.9);
        tab.position.y = i * 0.95;
        sstableGroup.add(tab);
      }
    }
    scene.add(sstableGroup);
    nodeGroups["sstable"] = sstableGroup;

    // 6. K-Way Compactor (06) - Neon Turbine
    const compactorGroup = new THREE.Group();
    compactorGroup.position.set(1.8, -2.4, 4.2);
    {
      const { group: core } = createObsidianNode(2.4, 1.4, 2.4, 0xec4899, "compactor", 0.9);
      compactorGroup.add(core);

      // Dual Intersecting Glowing Gyro Rings
      const r1 = new THREE.Mesh(
        new THREE.TorusGeometry(1.6, 0.04, 12, 32),
        new THREE.MeshBasicMaterial({ color: 0xec4899 })
      );
      r1.rotation.x = Math.PI / 3;
      compactorGroup.add(r1);

      const r2 = new THREE.Mesh(
        new THREE.TorusGeometry(1.6, 0.04, 12, 32),
        new THREE.MeshBasicMaterial({ color: 0xa855f7 })
      );
      r2.rotation.y = Math.PI / 3;
      compactorGroup.add(r2);
    }
    scene.add(compactorGroup);
    nodeGroups["compactor"] = compactorGroup;

    // 7. Pub/Sub Broker Hub (07) - Gold Beacon with Satellites
    const pubsubGroup = new THREE.Group();
    pubsubGroup.position.set(-4.2, -1.6, 3.2);
    {
      const { group: hub } = createObsidianNode(2.0, 1.4, 2.0, 0xeab308, "pubsub", 0.95);
      pubsubGroup.add(hub);

      // 4 Floating Satellites
      for (let i = 0; i < 4; i++) {
        const angle = (i * Math.PI) / 2;
        const sat = new THREE.Mesh(
          new THREE.SphereGeometry(0.28, 16, 16),
          new THREE.MeshStandardMaterial({
            color: 0xeab308,
            emissive: 0xeab308,
            emissiveIntensity: 0.6
          })
        );
        sat.position.set(Math.cos(angle) * 2.2, 0, Math.sin(angle) * 2.2);
        sat.userData = { nodeId: "pubsub" };
        pubsubGroup.add(sat);
        interactiveMeshes.push(sat);

        const beamGeom = new THREE.BufferGeometry().setFromPoints([
          new THREE.Vector3(0, 0, 0),
          new THREE.Vector3(Math.cos(angle) * 2.2, 0, Math.sin(angle) * 2.2)
        ]);
        const beam = new THREE.Line(
          beamGeom,
          new THREE.LineBasicMaterial({ color: 0xeab308, transparent: true, opacity: 0.45 })
        );
        pubsubGroup.add(beam);
      }
    }
    scene.add(pubsubGroup);
    nodeGroups["pubsub"] = pubsubGroup;

    // High-Tech Luminous Data Conduits (Catmull-Rom Arches)
    interface FlowConduit {
      flow: FlowType;
      curve: THREE.CatmullRomCurve3;
      tubeMesh: THREE.Mesh;
      colorHex: number;
    }

    const conduits: FlowConduit[] = [];

    const makeConduit = (
      p1: [number, number, number],
      p2: [number, number, number],
      colorHex: number,
      flow: FlowType,
      midYBonus = 1.4
    ) => {
      const v1 = new THREE.Vector3(...p1);
      const v2 = new THREE.Vector3(...p2);
      const mid = new THREE.Vector3().addVectors(v1, v2).multiplyScalar(0.5);
      mid.y += midYBonus;

      const curve = new THREE.CatmullRomCurve3([v1, mid, v2]);
      const tubeGeom = new THREE.TubeGeometry(curve, 40, 0.07, 8, false);
      const tubeMat = new THREE.MeshStandardMaterial({
        color: colorHex,
        emissive: colorHex,
        emissiveIntensity: 0.25,
        roughness: 0.3,
        transparent: true,
        opacity: 0.35
      });
      const tubeMesh = new THREE.Mesh(tubeGeom, tubeMat);
      scene.add(tubeMesh);

      conduits.push({ flow, curve, tubeMesh, colorHex });
    };

    // Build Conduits
    makeConduit([-7, 1.8, 0], [-2.5, 3.8, -3.5], 0xf59e0b, "write", 1.8); // Client -> WAL
    makeConduit([-7, 1.8, 0], [0, 2.2, 1.2], 0x10b981, "write", 1.0);     // Client -> MemTable
    makeConduit([-7, 1.8, 0], [0, 2.2, 1.2], 0x10b981, "read", 1.0);      // Client -> MemTable
    makeConduit([0, 2.2, 1.2], [4.2, 0.8, -3.2], 0x06b6d4, "read", 1.2);   // MemTable -> Bloom
    makeConduit([4.2, 0.8, -3.2], [6.5, 0.5, 2], 0xa855f7, "read", 1.0);  // Bloom -> SSTable
    makeConduit([0, 2.2, 1.2], [6.5, 1.0, 2], 0xa855f7, "compact", 1.6);  // MemTable -> Flush SSTable
    makeConduit([6.5, -0.5, 2], [1.8, -2.4, 4.2], 0xec4899, "compact", 0.9); // SSTable -> Compactor
    makeConduit([-7, 1.8, 0], [-4.2, -1.6, 3.2], 0xeab308, "pubsub", 1.1);  // Client -> PubSub

    // Animated Glowing Laser Energy Pulses (Data Packets)
    const packetsPerConduit = 3;
    const packetMeshes: {
      mesh: THREE.Mesh;
      conduit: FlowConduit;
      t: number;
      speed: number;
    }[] = [];

    const packetGeom = new THREE.SphereGeometry(0.22, 16, 16);

    conduits.forEach((c) => {
      for (let i = 0; i < packetsPerConduit; i++) {
        const pMat = new THREE.MeshStandardMaterial({
          color: c.colorHex,
          emissive: c.colorHex,
          emissiveIntensity: 1.5,
          roughness: 0.1
        });
        const mesh = new THREE.Mesh(packetGeom, pMat);
        scene.add(mesh);
        packetMeshes.push({
          mesh,
          conduit: c,
          t: i / packetsPerConduit + Math.random() * 0.1,
          speed: 0.42 + Math.random() * 0.24
        });
      }
    });

    const raycaster = new THREE.Raycaster();
    const pointer = new THREE.Vector2();
    const orbit = { radius: 25, theta: 0.82, phi: 1.05 };
    const updateCamera = () => {
      camera.position.setFromSphericalCoords(orbit.radius, orbit.phi, orbit.theta);
      camera.lookAt(0, 0.4, 0);
    };
    updateCamera();

    const nodeAt = (e: PointerEvent | MouseEvent): string | undefined => {
      const rect = dom.getBoundingClientRect();
      pointer.set(((e.clientX - rect.left) / rect.width) * 2 - 1, -((e.clientY - rect.top) / rect.height) * 2 + 1);
      raycaster.setFromCamera(pointer, camera);
      return raycaster.intersectObjects(interactiveMeshes, false)[0]?.object.userData.nodeId;
    };

    const dom = renderer.domElement;
    // Vertical swipes scroll the page, horizontal ones orbit
    dom.style.touchAction = "pan-y";
    let drag: { x: number; y: number } | null = null;

    const onPointerDown = (e: PointerEvent) => {
      drag = { x: e.clientX, y: e.clientY };
      dom.setPointerCapture(e.pointerId);
    };
    const onPointerMove = (e: PointerEvent) => {
      if (!drag) {
        dom.style.cursor = nodeAt(e) ? "pointer" : "grab";
        return;
      }
      if (e.clientX === drag.x && e.clientY === drag.y) return;
      latest.current.onDrag();
      orbit.theta -= (e.clientX - drag.x) * 0.007;
      orbit.phi = Math.max(0.15, Math.min(Math.PI / 2 - 0.05, orbit.phi - (e.clientY - drag.y) * 0.007));
      drag = { x: e.clientX, y: e.clientY };
      updateCamera();
    };
    const onPointerEnd = () => {
      drag = null;
    };
    const onClick = (e: MouseEvent) => {
      const id = nodeAt(e);
      if (id) latest.current.onSelect(id);
    };
    dom.addEventListener("pointerdown", onPointerDown);
    dom.addEventListener("pointermove", onPointerMove);
    dom.addEventListener("pointerup", onPointerEnd);
    dom.addEventListener("pointercancel", onPointerEnd);
    dom.addEventListener("click", onClick);

    const still = prefersReducedMotion();
    const labelPosition = new THREE.Vector3();
    let elapsed = 0;

    const draw = (delta: number) => {
      // Dragging and switching flows still work without motion
      if (!still) {
        elapsed += delta;
        if (latest.current.orbiting) {
          orbit.theta += delta * 0.06;
          updateCamera();
        }
      }

      clientCore.rotation.y = elapsed * 1.5;
      clientCore.rotation.x = elapsed * 0.8;
      walGroup.rotation.y = elapsed * 0.5;
      memtableGroup.position.y = 2.2 + Math.sin(elapsed * 1.8) * 0.12;
      compactorGroup.rotation.y = -elapsed * 0.8;
      pubsubGroup.rotation.y = elapsed * 0.35;

      conduits.forEach((c) => {
        const isCurrent = c.flow === latest.current.flow;
        const mat = c.tubeMesh.material as THREE.MeshStandardMaterial;
        mat.opacity = isCurrent ? 0.85 : 0.08;
        mat.emissiveIntensity = isCurrent ? 0.8 : 0.02;
      });

      packetMeshes.forEach((pkt) => {
        pkt.mesh.visible = pkt.conduit.flow === latest.current.flow;
        if (!pkt.mesh.visible) return;
        if (!still) pkt.t = (pkt.t + pkt.speed * delta) % 1;
        pkt.mesh.position.copy(pkt.conduit.curve.getPointAt(pkt.t));
      });

      for (const { id } of ARCHITECTURE_NODES) {
        const label = labelRefs.current[id];
        if (!label) continue;
        nodeGroups[id].getWorldPosition(labelPosition);
        labelPosition.y += 1.8;
        labelPosition.project(camera);
        const x = ((labelPosition.x + 1) * width) / 2;
        const y = ((1 - labelPosition.y) * height) / 2;
        const inside = labelPosition.z <= 1 && x > 20 && x < width - 20 && y > 20 && y < height - 20;
        label.style.visibility = inside ? "visible" : "hidden";
        label.style.transform = `translate(${x}px, ${y}px) translate(-50%, -50%)`;
      }

      renderer.render(scene, camera);
    };

    const stop = runWhileVisible(container, true, draw);

    // Track the container itself: it stretches with the inspector panel, not just the window
    const resizeObserver = new ResizeObserver(() => {
      width = container.clientWidth;
      height = container.clientHeight;
      camera.aspect = width / height;
      camera.updateProjectionMatrix();
      renderer.setSize(width, height);
    });
    resizeObserver.observe(container);

    return () => {
      stop();
      resizeObserver.disconnect();
      disposeScene(scene, renderer);
    };
  }, []);

  return (
    <>
      <div ref={containerRef} className="absolute inset-0 cursor-grab active:cursor-grabbing" aria-hidden="true" />
      {ARCHITECTURE_NODES.map((node) => {
        const isSelected = selectedId === node.id;
        return (
          <button
            key={node.id}
            ref={(el) => {
              labelRefs.current[node.id] = el;
            }}
            type="button"
            // The list of layers below the diagram does the same for keyboards
            tabIndex={-1}
            aria-hidden="true"
            onClick={() => onSelect(node.id)}
            style={{ visibility: "hidden", borderColor: isSelected ? node.accentColor : "#27273a" }}
            className={`absolute top-0 left-0 z-20 px-2.5 py-1 rounded-[6px] border-0 font-mono text-[11px] flex items-center gap-1.5 ${
              isSelected ? "bg-black/90 ring-1" : "bg-[#09090b]/80"
            }`}
          >
            <span className="w-1.5 h-1.5 rounded-full" style={{ backgroundColor: node.accentColor }} />
            <span className="text-[#9ca3af] font-semibold">{node.tag}</span>
            <span className="text-white font-medium">{node.short}</span>
          </button>
        );
      })}
    </>
  );
}
