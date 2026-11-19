"""RUN_VIDEOTOOLBOX=1 requires actual vehicle hardware; never a software substitute."""
import os
from fractions import Fraction
import av
import numpy as np
from PIL import Image
import pytest
from aiortc.codecs.h264 import H264PayloadDescriptor
from fleetsentinel_ingest.live_codec import VideoToolboxH264Encoder
from fleetsentinel_ingest.live_media import stamp_preview, read_timing

@pytest.mark.skipif(os.environ.get("RUN_VIDEOTOOLBOX") != "1", reason="explicit Mac hardware gate")
def test_native_encoder_no_delayed_frames_crc_colour_resize_and_bitrate():
    enc = VideoToolboxH264Encoder()
    dec = av.CodecContext.create("h264", "r")
    expected=[];received=[];psnr=[];keys=[]
    for i in range(36):
        pixels=np.zeros((540,960,3), dtype=np.uint8)
        pixels[:,:320,0]=220;pixels[:,320:640,1]=220;pixels[:,640:,2]=220
        pixels[50:150,(i*10)%500:(i*10)%500+50]=255
        sim=1794234567000000+i*83334;wall=sim+1234567
        expected.append((sim,wall))
        source=stamp_preview(Image.fromarray(pixels),sim,captured_wall_us=wall,low_bandwidth=i>=18)
        frame=av.VideoFrame.from_image(source)
        frame.pts=i*7500;frame.time_base=Fraction(1,90000)
        if i==18:enc.target_bitrate=500000
        payloads,ts=enc.encode(frame,force_keyframe=i==25)
        assert ts==i*7500
        data=b"".join(H264PayloadDescriptor.parse(p)[1] for p in payloads)
        pictures=dec.decode(av.Packet(data))
        assert len(pictures)==1
        picture=pictures[0]
        if picture.key_frame:keys.append(i)
        image=picture.to_image()
        received.append(read_timing(image))
        delta=np.asarray(source).astype(float)[16:]-np.asarray(image).astype(float)[16:]
        psnr.append(10*np.log10(255**2/max(np.mean(delta**2),1e-12)))
    assert received==expected
    assert 25 in keys and max(b-a for a,b in zip(keys, keys[1:]))<=6
    assert min(psnr)>30,psnr
    assert not enc.codec.encode(None)
