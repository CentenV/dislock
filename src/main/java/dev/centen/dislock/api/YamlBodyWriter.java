package dev.centen.dislock.api;

import dev.centen.dislock.lock.LockJson;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.core.StreamingOutput;
import jakarta.ws.rs.ext.MessageBodyWriter;
import jakarta.ws.rs.ext.Provider;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.annotation.Annotation;
import java.lang.reflect.Type;

/** Writes response entities as YAML for clients that send {@code Accept: application/yaml}. */
@Provider
@Produces({YamlBodyWriter.APPLICATION_YAML, YamlBodyWriter.APPLICATION_X_YAML, YamlBodyWriter.TEXT_YAML})
public class YamlBodyWriter implements MessageBodyWriter<Object> {

    public static final String APPLICATION_YAML = "application/yaml";
    public static final String APPLICATION_X_YAML = "application/x-yaml";
    public static final String TEXT_YAML = "text/yaml";

    @Override
    public boolean isWriteable(Class<?> type, Type genericType, Annotation[] annotations, MediaType mediaType) {
        return !(byte[].class.equals(type) || String.class.equals(type) || InputStream.class.isAssignableFrom(type)
                || StreamingOutput.class.isAssignableFrom(type));
    }

    @Override
    public void writeTo(Object value, Class<?> type, Type genericType, Annotation[] annotations, MediaType mediaType,
                        MultivaluedMap<String, Object> httpHeaders, OutputStream entityStream) {
        LockJson.YAML.writeValue(entityStream, value);
    }

    public static boolean isYaml(MediaType type) {
        return type != null && type.getSubtype().toLowerCase().endsWith("yaml");
    }

    /** Whether the client's most preferred acceptable type is YAML. */
    public static boolean prefersYaml(HttpHeaders headers) {
        return headers != null && !headers.getAcceptableMediaTypes().isEmpty()
                && isYaml(headers.getAcceptableMediaTypes().getFirst());
    }
}
