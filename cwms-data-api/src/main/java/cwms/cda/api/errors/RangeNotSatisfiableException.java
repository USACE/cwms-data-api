package cwms.cda.api.errors;

public class RangeNotSatisfiableException extends IllegalArgumentException {
    private final long totalBytes;

    public RangeNotSatisfiableException(String message, long totalBytes) {
        super(message);
        this.totalBytes = totalBytes;
    }

    public long getTotalBytes() {
        return totalBytes;
    }
}
