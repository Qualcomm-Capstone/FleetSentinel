"""Hostile request ordering against the actual browser and control server."""
import asyncio


async def camera_ordering(page, control):
    results = []
    for delay_request in (True, False):
        first_seen, release, first_done, second_done = [asyncio.Event() for _ in range(4)]
        state = {}

        async def route_change(route):
            if route.request.method != "PATCH":
                return await route.continue_()
            body = route.request.post_data_json
            if body.get("camera") == "CAM_BACK":
                if delay_request:
                    first_seen.set()
                    await release.wait()
                response = await route.fetch()
                if not delay_request:
                    first_seen.set()
                    await release.wait()
                await route.fulfill(response=response)
                first_done.set()
            elif body.get("camera") == "CAM_FRONT":
                response = await route.fetch()
                state.update(await response.json())
                await route.fulfill(response=response)
                second_done.set()
            else:
                await route.continue_()

        pattern = "**/api/live/views/*"
        await page.route(pattern, route_change)
        try:
            await page.get_by_role("combobox", name="카메라 선택").select_option("CAM_BACK")
            await asyncio.wait_for(first_seen.wait(), 5)
            await page.get_by_role("combobox", name="카메라 선택").select_option("CAM_FRONT")
            await asyncio.wait_for(second_done.wait(), 5)
            release.set()
            await asyncio.wait_for(first_done.wait(), 5)
            await asyncio.sleep(.2)
            assert await page.get_by_role("combobox", name="카메라 선택").input_value() == "CAM_FRONT"
            assert control.sessions.get(state["id"])["camera"] == "CAM_FRONT"
            results.append(dict(delayed="request" if delay_request else "response",
                                camera="CAM_FRONT", mutation_version=state["mutation_version"]))
        finally:
            release.set()
            await page.unroute(pattern, route_change)
    return results
