package calm.io;

import calm.model.RawPoint;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/** ts.raw value bytes -> RawPoint. Unparseable records become null and are skipped. */
public class RawPointDeserializer implements DeserializationSchema<RawPoint> {
    @Override
    public RawPoint deserialize(byte[] message) {
        return Json.parseRawPoint(message);
    }

    @Override
    public boolean isEndOfStream(RawPoint nextElement) {
        return false;   // unbounded; end of a run is signalled through the watermark (D-12)
    }

    @Override
    public TypeInformation<RawPoint> getProducedType() {
        return TypeInformation.of(RawPoint.class);
    }
}
