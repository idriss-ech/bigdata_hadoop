import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.WritableComparable;

/**
 * Clé composite pour le Job 2 : pays + tag + count
 * Utilisée pour le tri et le groupement personnalisés.
 */
public class CountryTagCount implements WritableComparable<CountryTagCount> {

    private String country;
    private String tag;
    private int count;

    public CountryTagCount() {
        this.country = "";
        this.tag = "";
        this.count = 0;
    }

    public CountryTagCount(String country, String tag, int count) {
        this.country = country;
        this.tag = tag;
        this.count = count;
    }

    public String getCountry() {
        return country;
    }

    public void setCountry(String country) {
        this.country = country;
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
    public int compareTo(CountryTagCount other) {
        // Comparaison naturelle : par pays, puis count décroissant
        int cmp = this.country.compareTo(other.country);
        if (cmp != 0) {
            return cmp;
        }
        // Count décroissant (le plus grand en premier)
        return Integer.compare(other.count, this.count);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeUTF(country);
        out.writeUTF(tag);
        out.writeInt(count);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        country = in.readUTF();
        tag = in.readUTF();
        count = in.readInt();
    }

    @Override
    public String toString() {
        return country + ":" + tag + ":" + count;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;
        CountryTagCount that = (CountryTagCount) o;
        return count == that.count &&
                country.equals(that.country) &&
                tag.equals(that.tag);
    }

    @Override
    public int hashCode() {
        int result = country.hashCode();
        result = 31 * result + tag.hashCode();
        result = 31 * result + count;
        return result;
    }
}
