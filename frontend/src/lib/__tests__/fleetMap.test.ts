import { describe, expect, it } from 'vitest';
import { poseAt } from '../fleetMap';
const poses=[{t:0,lat:42.35,lon:-71.05},{t:100,lat:42.351,lon:-71.051},{t:200,lat:42.352,lon:-71.052}];
describe('recorded map positions',()=>{
  it('uses the latest actual sample without inventing or swapping coordinates',()=>{
    expect(poseAt(poses,150)).toEqual(poses[1]);
    expect(poseAt(poses,100)).toEqual(poses[1]);
  });
  it('clamps playback boundaries and supports seeking backwards',()=>{
    expect(poseAt(poses,500)).toEqual(poses[2]);
    expect(poseAt(poses,-1)).toEqual(poses[0]);
    expect(poseAt(poses,10)).toEqual(poses[0]);
  });
});
