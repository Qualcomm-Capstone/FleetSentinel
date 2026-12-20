"""Sensor layout and simulation-time schedules; no Webots SDK dependency.

The nuScenes profile matches channel counts, image size and nominal capture
rates. Mounts are a documented synthetic rig on a Tesla, not Renault extrinsics.
"""
import math
from pathlib import Path

CAMERAS = {
    "CAM_FRONT": (0, (0.8, 0, .12), 70),
    "CAM_FRONT_LEFT": (55, (.5, .55, .12), 70),
    "CAM_FRONT_RIGHT": (-55, (.5, -.55, .12), 70),
    "CAM_BACK": (180, (-.8, 0, .12), 110),
    "CAM_BACK_LEFT": (125, (-.5, .55, .12), 70),
    "CAM_BACK_RIGHT": (-125, (-.5, -.55, .12), 70),
}
RADARS = {
    "RADAR_FRONT": (0, (2.9, 0, -1.0)),
    "RADAR_FRONT_LEFT": (55, (2.1, 1.15, -1.0)),
    "RADAR_FRONT_RIGHT": (-55, (2.1, -1.15, -1.0)),
    "RADAR_BACK_LEFT": (125, (-2.2, 1.15, -1.0)),
    "RADAR_BACK_RIGHT": (-125, (-2.2, -1.15, -1.0)),
}
# Static simplified cars with real radarCrossSection and known bounding boxes.
TARGETS = [(f"PARKED_{i}_{side}", (float(x), float(side * 4.8), .72))
           for i, x in enumerate((-12, 20, 50, 85, 120)) for side in (-1, 1)]
TARGETS += [("FRONT_TARGET", (140., -2.5, .72))]


class SampleClock:
    """Quantize requested sample instants upward to 10ms physics ticks.

At 12Hz gaps are 80/90ms; at 13Hz 70/80ms. Never relabel an old image
with an idealized timestamp. Each device is rearmed for the next actual gap.
"""
    def __init__(self, hz, tick_ms=10):
        if type(hz) is not int or hz <= 0 or hz * tick_ms > 1000:
            raise ValueError("integer rate must fit the physics clock")
        self.hz, self.tick_ms, self.index = hz, tick_ms, 1

    @property
    def due_tick(self):
        denominator = self.hz * self.tick_ms
        return (self.index * 1000 + denominator - 1) // denominator

    def advance(self):
        previous = self.due_tick
        self.index += 1
        return (self.due_tick - previous) * self.tick_ms


def profile_spec(profile):
    if profile not in ("basic", "nuscenes"):
        raise ValueError("unknown Webots profile")
    full = profile == "nuscenes"
    names = list(CAMERAS) if full else ["CAM_FRONT"]
    result = {name: dict(kind="camera", hz=12 if full else 10,
                         width=1600 if full else 320, height=900 if full else 180,
                         encoding="image/jpeg" if full else "image/png") for name in names}
    result["LIDAR_TOP"] = dict(kind="lidar", hz=20 if full else 10,
                                layers=32 if full else 16, horizontal_resolution=1080 if full else 256,
                                encoding="application/x-webots-lidar")
    if full:
        result.update({name: dict(kind="radar", hz=13, internal_sampling_ms=10, encoding="json") for name in RADARS})
    return result


def make_world(base, profile):
    if profile == "basic":
        return base
    profile_spec(profile)
    # Upstream geometry/dynamics, with one exposed field to exclude the ego
    # vehicle from the Webots radar target list. Other vehicles remain targets.
    proto = Path(__file__).resolve().parents[2] / "exploration/webots/protos/SensorVehicle.proto"
    base = base.replace("https://raw.githubusercontent.com/cyberbotics/webots/R2025a/projects/vehicles/protos/tesla/TeslaModel3.proto",
                        str(proto)).replace("\nTeslaModel3 {", "\nSensorVehicle {")
    nodes = []
    for name, (yaw, xyz, fov) in CAMERAS.items():
        nodes.append(f'''DEF {name} Camera {{
          translation {' '.join(map(str, xyz))} rotation 0 0 1 {math.radians(yaw)}
          name "{name}" width 1600 height 900 fieldOfView {math.radians(fov)} near 0.1 far 150
        }}''')
    nodes.append('''DEF LIDAR_TOP Lidar {
      translation 0 0 0.3 name "LIDAR_TOP" horizontalResolution 1080 numberOfLayers 32
      fieldOfView 1.570795 verticalFieldOfView 0.698132 tiltAngle -0.349
      type "rotating" defaultFrequency 20 minFrequency 5 maxFrequency 20
      near 0.1 minRange 1 maxRange 70
    }''')
    for name, (yaw, xyz) in RADARS.items():
        nodes.append(f'''DEF {name} Radar {{
          translation {' '.join(map(str, xyz))} rotation 0 0 1 {math.radians(yaw)} name "{name}"
          minRange 0.5 maxRange 250 horizontalFieldOfView 1.570796 verticalFieldOfView 0.35
          frequency 77 minRadialSpeed 0 maxRadialSpeed 0 minAbsoluteRadialSpeed 0
          occlusion TRUE
        }}''')
    start = base.index("  sensorsSlotTop [")
    end = base.index("\n  ]", start)
    world = base[:start] + "  sensorsSlotTop [\n    " + "\n    ".join(nodes) + base[end:]
    for name, xyz in TARGETS:
        world += f'''\nDEF {name} Solid {{
          translation {' '.join(map(str, xyz))} name "{name}" radarCrossSection 100
          children [ Shape {{ appearance PBRAppearance {{ baseColor 0.65 0.2 0.13 roughness 0.5 metalness 0 }}
            geometry Box {{ size 4.4 1.8 1.4 }} }} ]
          boundingObject Box {{ size 4.4 1.8 1.4 }}
        }}\n'''
    return world
