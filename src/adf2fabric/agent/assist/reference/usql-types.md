<!-- U-SQL simple built-in types. Source: https://learn.microsoft.com/en-us/archive/usql/data-types/built-in/simple-built-in-u-sql-types (and its numeric, textual, temporal and other pages) (read 2026-11-24). Creative Commons Attribution 4.0. Quoted unchanged except that examples are left out. -->
## numeric types and literals
U-SQL�s built-in numeric types are:
byte byte? 
sbyte sbyte? 
int int? 
uint uint? 
long long? 
ulong ulong? 
float float? 
double double? 
decimal decimal? 
short short? 
ushort ushort? 
The grammar rules use Numeric_Type to refer to one of these types.
They follow the C# rules regarding ranges and how they treat literals. For more information see Types (C# Reference).
See Also
Simple Built-In U-SQL Types
Data Types and Literals (U-SQL)

## textual types and literals
U-SQL�s built-in textual types are:
char char? 
string 
The grammar rules use Textual_Type to refer to one of these types.
String and character literals follow the C# string and character literals. In particular, this means that character literals are demarked by single quotes such as 'c', while string literals are enclosed with double quotes, e.g., "string". Note the difference here from ANSI SQL where strings and characters both are using single quotes and the double quotes are being used to define quoted identifiers!
U-SQL textual types currently do not support culturally aware sort orders and are always ordered according to their Unicode UTF-8 encoding byte order.
U-SQL supports both the regular C# string literals and the verbatim C# string literals.
The regular C# string literals require characters such as the double quote, backslash or carriage return and linefeed to be escape as in the examples below:
"\"Hello\" I said" 
"a\\b\\c" 
"a\r\nb\r\nc" 
Verbatim C# string literals simplify the handling of such characters by prepending the @ character in front of the starting double quote of the string. In this case, double quotes are being doubled for escaping but all other values do not have to be escaped. The above regular strings can be written as verbatim strings as follows:
@"""Hello"" I said" 
@"a\b\c" 
@"a 
b 
c" 
Limits
The maximal size of a column of type string is 128kB in U-SQL (based on the byte count of the string value represented in UTF-8 encoding).
See Also
Simple Built-In U-SQL Types
Data Types and Literals (U-SQL)

## temporal types and literals
U-SQL�s built-in temporal types are:
DateTime DateTime? 
The grammar rules use Temporal_Type to refer to one of these types.
U-SQL�s temporal types do not have a built-in literal form, but require the standard C# construction mechanisms such as DateTime.Parse() or new DateTime(). Note that these constructions with simple string and number parameters are constant folded (executed at compile time) and thus are similar to a built-in literal.
See Also
Simple Built-In U-SQL Types
Data Types and Literals (U-SQL)
[Date & Time](../../../operators/csharp-functions-and-operators.md#Date & Time)

## other simple built in types and literals
U-SQL�s also supports the following simple built-in types:
bool bool? 
Guid Guid? 
byte[] 
The grammar rules use Other_Type to refer to one of these types.
The maximal size of a column of type byte[] is the same as the maximal size of a row which currently is 4MB.
The built-in type bool uses the standard C# literals true and false.
The built-in type Guid does not have a built-in literal form, but requires the standard C# construction mechanisms such as Guid.Parse() or new Guid(). Note that these constructions with simple string parameters are constant folded (executed at compile time) and thus are similar to a built-in literal.
The built-in type byte[] does not have a built-in literal form, but accepts the standard C# construction new byte[] {} as a constant-foldable constructor.
See Also
Simple Built-In U-SQL Types
Data Types and Literals (U-SQL)
