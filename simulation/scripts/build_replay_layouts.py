"""Build synchronized 1+5 camera layouts without duplicating recording data."""
from pathlib import Path
import rerun.blueprint as b

out = Path(__file__).resolve().parents[2] / "frontend/public/replay-layouts"
out.mkdir(parents=True, exist_ok=True)
cameras = {
    "CAM_FRONT": "Front", "CAM_BACK": "Rear",
    "CAM_FRONT_LEFT": "Front left", "CAM_FRONT_RIGHT": "Front right",
    "CAM_BACK_LEFT": "Rear left", "CAM_BACK_RIGHT": "Rear right",
}

def view(camera):
    return b.Spatial2DView(origin=f"world/ego/{camera}", name=cameras[camera])

# Preserve the application IDs in existing exports.
for prefix, application in [
    ("", "FleetSentinel — sensor replay"),
    ("nuscenes-", "FleetSentinel — nuScenes replay"),
]:
    for main in cameras:
        side = [c for c in cameras if c != main]
        desktop = b.Vertical(
            b.Horizontal(view(main), b.Vertical(view(side[0]), view(side[1])),
                         column_shares=[2, 1]),
            b.Horizontal(*(view(c) for c in side[2:])),
            row_shares=[2, 1],
        )
        mobile = b.Vertical(
            view(main),
            b.Horizontal(view(side[0]), view(side[1])),
            b.Horizontal(view(side[2]), view(side[3])),
            view(side[4]),
            row_shares=[2, 1, 1, 1],
        )
        for suffix, layout in [("", desktop), ("-mobile", mobile)]:
            b.Blueprint(layout, collapse_panels=True, auto_layout=False, auto_views=False).save(
                application, str(out / f"{prefix}{main}{suffix}.rbl"))
    b.Blueprint(
        b.Horizontal(
            b.Spatial3DView(origin="world", name="Vehicle & sensors"),
            b.Vertical(view("CAM_FRONT"), view("CAM_BACK")),
        ), collapse_panels=True,
    ).save(application, str(out / f"{prefix}sensors.rbl"))
print("Saved synchronized camera wall layouts for both recording formats")
