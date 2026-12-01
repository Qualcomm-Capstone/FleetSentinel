"""Explicit synthetic moving-camera input for duration tests, not driving data."""
import io

from PIL import Image, ImageDraw

from fleetsentinel_ingest.nuscenes_player import SensorEvent


class SyntheticCamera(SensorEvent):
    def raw_bytes(self, dataroot):
        frame = self.sensor_time * 12 // 1_000_000
        color = (22, 60, 105) if self.channel.endswith("CAM_FRONT") else (90, 35, 20)
        picture = Image.new("RGB", (960, 540), color)
        draw = ImageDraw.Draw(picture)
        x, y = int(frame * 7 % 820), int(frame * 3 % 380)
        draw.rectangle((x, y, x + 140, y + 140), fill=(210, 180, 70))
        draw.text((20, 480), f"SYNTHETIC TEST | {self.channel} | frame {frame}", fill="white")
        output = io.BytesIO()
        picture.save(output, format="JPEG", quality=80)
        return output.getvalue()


def synthetic_events(seconds):
    for index in range(seconds * 12):
        stamp = index * 1_000_000 // 12
        yield SensorEvent(stamp, "signal", "test_clock", row=dict(
            scene_id="synthetic-duration-test", channel="test_clock", sensor_time=stamp,
            log_time=stamp, values_num={"frame_index": index}, values_vec={},
            values_str={"source": "synthetic_duration_test"}))
        for camera in ("CAM_FRONT", "CAM_BACK"):
            yield SyntheticCamera(stamp, "raw", "/camera/" + camera, encoding="image/jpeg")


def synthetic_calibration():
    return {camera: dict(channel=camera, source="synthetic_duration_test", width=960, height=540,
                        translation=[0, 0, 0], rotation=[1, 0, 0, 0], camera_intrinsic=[])
            for camera in ("CAM_FRONT", "CAM_BACK")}
