import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.WritableComparable;

/**
 * Classe pour stocker un tag et son nombre d'occurrences.
 * Implémente Comparable pour être utilisée avec MinMaxPriorityQueue.
 */
public class StringAndInt implements WritableComparable<StringAndInt> {

    private String tag;
    private int count;

    public StringAndInt() {
        this.tag = "";
        this.count = 0;
    }

    public StringAndInt(String tag, int count) {
        this.tag = tag;
        this.count = count;
    }

    public String getTag() {
        return tag;
    }

    public void setTag(String tag) {
        this.tag = tag;
    }

    public int getCount() {
        return count;
    }

    public void setCount(int count) {
        this.count = count;
    }

    @Override
    public int compareTo(StringAndInt other) {
        // Compare par count (ordre décroissant pour avoir les plus grands en premier)
        return Integer.compare(other.count, this.count);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeUTF(tag);
        out.writeInt(count);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        tag = in.readUTF();
        count = in.readInt();
    }

    @Override
    public String toString() {
        return tag + ":" + count;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;
        StringAndInt that = (StringAndInt) o;
        return count == that.count && tag.equals(that.tag);
    }

    @Override
    public int hashCode() {
        int result = tag.hashCode();
        result = 31 * result + count;
        return result;
    }
}
