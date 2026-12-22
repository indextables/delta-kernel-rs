// Prints the rows of spark_timestamp_casts.txt:
//   jshell --class-path "$SPARK_HOME/jars/*" -s spark_timestamp_casts.jsh
// Java 17 also needs -R--add-opens=java.base/<package>=ALL-UNNAMED for java.nio, java.lang,
// sun.nio.ch and sun.util.calendar.
import org.apache.spark.sql.catalyst.expressions.*;
import org.apache.spark.sql.types.*;
import org.apache.spark.unsafe.types.UTF8String;
import java.util.*;
var utc = scala.Option.apply("UTC");
Object cast(String s, DataType t) { return Cast$.MODULE$.apply(new Literal(UTF8String.fromString(s), StringType$.MODULE$), t, utc, false).eval(null); }
String esc(String s) { var b = new StringBuilder(); s.codePoints().forEach(c -> { if (c == '\\') b.append("\\\\"); else if (c < 0x21 && c != ' ' || c >= 0x7f) b.append(String.format("\\u{%x}", c)); else b.appendCodePoint(c); }); return b.toString(); }
var rows = new LinkedHashSet<String>();
void row(String l, String d, String sep, String c, String z, String r) {
  var s = l + d + sep + c + z + r; var a = cast(s, TimestampType$.MODULE$); var n = cast(s, TimestampNTZType$.MODULE$);
  rows.add(String.join("|", esc(l), esc(d), esc(sep), esc(c), esc(z), esc(r), a == null ? "NULL" : a.toString(), n == null ? "NULL" : n.toString())); }
String D = "2024-01-02";
String[][] pads = {{"",""},{" ",""},{""," "},{" "," "},{"\t\u0001",""},{"","\n\u007f"},{"  \t","\r  "},{"\u00a0",""},{"","\u00a0"},{"","\u2003"}};
for (var p : pads) for (var sep : new String[]{" ","T"}) for (var c : new String[]{"03:04:05","3:4:5","03:04:05.25","3:04:05.1234567"}) for (var z : new String[]{"","Z","+05:30","+5:30","-18:00","+19:00"}) row(p[0], D, sep, c, z, p[1]);
String[] zones = {"","Z","z","+00:00","-00:00","+0:00","+00","+0","+05:30","-05:30","+5:30","-5:30","+05:3","+5:3","-5:3","+05","-05","+5","-5","+0530","-0530","+530","+05:30:15","-05:30:15","+5:30:15","+05:30:5","+05:3:15","+053015","+05301","+00:00:01","+17:59","+17:59:59","+18:00","-18:00","+18","-18","+18:0","+1800","-1800","+18:00:00","+180000","+18:01","-18:01","+18:1","+1801","+18:00:01","-18:00:01","+18:30","+19:00","-19:00","+19","+1900","+23:59","-23:59","+24:00","+99:99","+05:59","+05:60","+0560","+05:30:60","+005:30","+05:030","+5:030","+","-","+:30","+05:","+05-30","+05:30:","+ 05:30","+05 :30","+05: 30"," Z","  Z"," +05:30"," +5:30","  -5:30"," +19:00","\tZ","\t+5:30","\u0001+05:30","++05:30","+-05:30","+05:30Z","Z+05:30","ZZ","\u221205:30","UTC","GMT","UT","UTC+5:30","UTC+05:30","GMT-5:30","UTC+19:00","America/Los_Angeles","PST","EST"," UTC","utc"};
for (var z : zones) for (var sep : new String[]{" ","T"}) for (var c : new String[]{"03:04:05","3:04:05.5"}) row("", D, sep, c, z, "");
String[] clocks = {"03:04:05","3:04:05","03:4:05","03:04:5","3:4:5","0:0:0","00:00:00","23:59:59","24:00:00","24:4:05","23:60:00","3:60:00","03:04:60","3:04:60","03:04:61","03:04:59.999999","03:04:59.9999999","03:04:05.","3:04:05.","03:04:05.1","03:04:05.123456","03:04:05.1234567","03:04:05.123456789","03:04:05.12345678901234567890","3:04:05.0000001","03:04:05..5","03:04:05 .5","03:04:05,5","03:04:05.5a","003:04:05","03:004:05","03:04:005",":04:05","03::05","03:04:","-3:04:05","+3:04:05","-03:04:05","03: 04:05"," 03:04:05","03 :04:05","03:04","3:4","03:04Z","03","3","030405","03.04.05","a3:04:05",""};
for (var c : clocks) for (var z : new String[]{"","Z","-5:30"}) row("", D, " ", c, z, "");
String[] dates = {"2024-01-02","2024-1-2","2024-1-02","2024-01-2","2024-02-29","2023-02-29","2024-13-02","2024-00-02","2024-01-32","2024-01-00","2024-001-02","2024-01-002","1969-12-31","1970-01-01","0001-01-01","1500-01-01","9999-12-31","24-01-02","024-01-02","02024-01-02","002024-01-02","0002024-01-02","12024-01-02","102024-01-02","300000-01-02","+2024-01-02","-2024-01-02","-0001-01-02","--2024-01-02","+24-01-02","2024/01/02","2024-01","2024","20240102","2024-+1-02","2024--1-02"};
for (var d : dates) for (var c : new String[]{"03:04:05","3:04:05.1234567"}) for (var z : new String[]{"","+5:30"}) row("", d, " ", c, z, "");
for (var d : new String[]{"2024-01-02","1969-12-31"}) for (var sep : new String[]{"t","  ","TT","_",""," T"}) for (var c : new String[]{"03:04:05","3:04:05"}) for (var z : new String[]{"","Z"}) row("", d, sep, c, z, "");
row("","2024-01-02","","","",""); row(" ","2024-01-02","","",""," "); row("   ","","","","","");
for (var r : rows) System.out.println(r);
/exit
