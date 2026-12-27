package io.fleetsentinel.api.clip.dto;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

public final class ClipJson {
    public static final JsonMapper MAPPER = JsonMapper.builder()
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).build();

    public String write(Object value) { return MAPPER.writeValueAsString(value); }
    public ClipApi.Create read(String value) { return MAPPER.readValue(value, ClipApi.Create.class); }
    public ClipApi.Complete parts(String value) { return MAPPER.readValue(value, ClipApi.Complete.class); }

    public String fingerprint(String metadata) {
        return HexFormat.of().formatHex(digest().digest(metadata.getBytes(StandardCharsets.UTF_8)));
    }

    public static MessageDigest digest() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
}
