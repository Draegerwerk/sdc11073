"""Unit tests for dataconverters module."""

import unittest
from collections.abc import Mapping, Sequence
from decimal import Decimal

from lxml import etree

from sdc11073.namespaces import default_ns_helper
from sdc11073.xml_types import dataconverters, dpws_types, msg_qnames, msg_types, pm_types, wsd_types


class TestDataConverters(unittest.TestCase):
    def test_decimal_converter(self):
        self.assertEqual(dataconverters.DecimalConverter.to_py('123'), Decimal(123))
        self.assertEqual(dataconverters.DecimalConverter.to_py('123.450'), Decimal('123.45'))
        self.assertIsNone(dataconverters.DecimalConverter.to_py(None))

        # to_xml handles floats, ints and Decimals identically
        self.assertEqual(dataconverters.DecimalConverter.to_xml(42), '42')
        self.assertEqual(dataconverters.DecimalConverter.to_xml(42.1), '42.1')
        self.assertEqual(dataconverters.DecimalConverter.to_xml(Decimal('42.1')), '42.1')
        self.assertEqual(dataconverters.DecimalConverter.to_xml(Decimal('42.0')), '42')
        self.assertEqual(dataconverters.DecimalConverter.to_xml(Decimal('42.100')), '42.1')
        self.assertEqual(dataconverters.DecimalConverter.to_xml(Decimal('0E-15')), '0')
        self.assertEqual(dataconverters.DecimalConverter.to_xml(Decimal('1.23E-1')), '0.123')

    def test_timestamp_converter(self):
        self.assertEqual(dataconverters.TimestampConverter.to_py('10000'), 10)
        self.assertEqual(dataconverters.TimestampConverter.to_py('10001'), 10.001)
        self.assertEqual(dataconverters.TimestampConverter.to_xml(10.0), '10000')
        self.assertEqual(dataconverters.TimestampConverter.to_xml(10), '10000')
        self.assertEqual(dataconverters.TimestampConverter.to_xml(10.001), '10001')

    def test_timestamp_converter_check_valid(self):
        # accepts float, int and Decimal, including zero
        for value in (0, 0.0, Decimal(0), 10, 10.001, Decimal('10.001')):
            self.assertIsNone(dataconverters.TimestampConverter.check_valid(value))
        # None is always allowed
        self.assertIsNone(dataconverters.TimestampConverter.check_valid(None))
        # wrong types are rejected
        for value in ('10', b'10', [10], object()):
            with self.assertRaises(ValueError):
                dataconverters.TimestampConverter.check_valid(value)
        # negative values are rejected
        for value in (-1, -0.001, Decimal(-1)):
            with self.assertRaises(ValueError):
                dataconverters.TimestampConverter.check_valid(value)

    def test_timestamp_converter_check_valid_disabled(self):
        # when STRICT_VALUE_CHECK is off, invalid values pass silently
        before = dataconverters.STRICT_VALUE_CHECK
        try:
            dataconverters.STRICT_VALUE_CHECK = False
            self.assertIsNone(dataconverters.TimestampConverter.check_valid('not a number'))
            self.assertIsNone(dataconverters.TimestampConverter.check_valid(-1))
        finally:
            dataconverters.STRICT_VALUE_CHECK = before

    def test_integer_converter_check_valid(self):
        # accepts int values, including negative and zero
        for value in (0, 1, -1, 1 << 40):
            self.assertIsNone(dataconverters.IntegerConverter.check_valid(value))
        # None is always allowed
        self.assertIsNone(dataconverters.IntegerConverter.check_valid(None))
        # non-int types are rejected
        for value in (1.0, Decimal(1), '1', [1], object()):
            with self.assertRaises(ValueError):
                dataconverters.IntegerConverter.check_valid(value)

    def test_integer_converter_check_valid_disabled(self):
        # when STRICT_VALUE_CHECK is off, invalid values pass silently
        before = dataconverters.STRICT_VALUE_CHECK
        try:
            dataconverters.STRICT_VALUE_CHECK = False
            self.assertIsNone(dataconverters.IntegerConverter.check_valid('not an int'))
        finally:
            dataconverters.STRICT_VALUE_CHECK = before

    def test_unsigned_int_converter_check_valid(self):
        converter = dataconverters.UnsignedIntConverter
        # accepts int values within [0, MAX]
        for value in (0, 1, 42, converter.MAX):
            self.assertIsNone(converter.check_valid(value))
        # None is always allowed
        self.assertIsNone(converter.check_valid(None))
        # negative and out-of-range ints are rejected
        for value in (-1, -(1 << 40), converter.MAX + 1):
            with self.assertRaises(ValueError):
                converter.check_valid(value)
        # non-int types are rejected (including values that are numerically in range)
        for value in (1.0, Decimal(1), '5', [1], object()):
            with self.assertRaises(ValueError):
                converter.check_valid(value)

    def test_unsigned_int_converter_check_valid_disabled(self):
        # when STRICT_VALUE_CHECK is off, invalid values pass silently
        before = dataconverters.STRICT_VALUE_CHECK
        try:
            dataconverters.STRICT_VALUE_CHECK = False
            self.assertIsNone(dataconverters.UnsignedIntConverter.check_valid(-1))
            self.assertIsNone(dataconverters.UnsignedIntConverter.check_valid('5'))
        finally:
            dataconverters.STRICT_VALUE_CHECK = before

    def test_boolean_converter_check_valid(self):
        # accepts bool values
        for value in (True, False):
            self.assertIsNone(dataconverters.BooleanConverter.check_valid(value))
        # None is always allowed
        self.assertIsNone(dataconverters.BooleanConverter.check_valid(None))
        # non-bool types are rejected, including ints (0/1 are not bools)
        for value in (0, 1, 1.0, 'true', [True], object()):
            with self.assertRaises(ValueError):
                dataconverters.BooleanConverter.check_valid(value)

    def test_boolean_converter_check_valid_disabled(self):
        # when STRICT_VALUE_CHECK is off, invalid values pass silently
        before = dataconverters.STRICT_VALUE_CHECK
        try:
            dataconverters.STRICT_VALUE_CHECK = False
            self.assertIsNone(dataconverters.BooleanConverter.check_valid(1))
        finally:
            dataconverters.STRICT_VALUE_CHECK = before

    def test_duration_converter_check_valid(self):
        # accepts int, float and Decimal values (including negative and zero)
        for value in (0, 1, -1, 1.5, Decimal('2.5')):
            self.assertIsNone(dataconverters.DurationConverter.check_valid(value))
        # None is always allowed
        self.assertIsNone(dataconverters.DurationConverter.check_valid(None))
        # non-numeric types are rejected
        for value in ('1.5', b'1', [1], object()):
            with self.assertRaises(ValueError):
                dataconverters.DurationConverter.check_valid(value)

    def test_duration_converter_check_valid_disabled(self):
        # when STRICT_VALUE_CHECK is off, invalid values pass silently
        before = dataconverters.STRICT_VALUE_CHECK
        try:
            dataconverters.STRICT_VALUE_CHECK = False
            self.assertIsNone(dataconverters.DurationConverter.check_valid('not a number'))
        finally:
            dataconverters.STRICT_VALUE_CHECK = before

    def test_boolean_converter(self):
        self.assertEqual(dataconverters.BooleanConverter.to_py('true'), True)
        self.assertEqual(dataconverters.BooleanConverter.to_py('false'), False)
        self.assertEqual(dataconverters.BooleanConverter.to_xml(False), 'false')
        self.assertEqual(dataconverters.BooleanConverter.to_xml(None), 'false')
        self.assertEqual(dataconverters.BooleanConverter.to_xml(0), 'false')
        self.assertEqual(dataconverters.BooleanConverter.to_xml(True), 'true')
        self.assertEqual(dataconverters.BooleanConverter.to_xml(42), 'true')


def _lxml_accepts(xsd_type: str, xml_value: str) -> bool:
    """Return True if lxml accepts xml_value as lexical representation of the built-in xsd_type.

    The reference is XSD 1.1 Part 2 (as required by BICEPS Corrigendum 1). lxml (libxml2) only implements
    XSD 1.0, but for the datatypes checked here (boolean, decimal, list whitespace) the lexical spaces of
    XSD 1.0 and 1.1 are identical, so lxml serves as an executable oracle for both.
    The value is set via the lxml API (not parsed), so it is validated exactly as given.
    """
    schema = etree.XMLSchema(
        etree.fromstring(
            '<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">'
            '<xs:element name="e"><xs:complexType>'
            f'<xs:attribute name="a" type="xs:{xsd_type}"/>'
            '</xs:complexType></xs:element></xs:schema>'
        )
    )
    element = etree.Element('e')
    try:
        element.set('a', xml_value)
    except ValueError:  # not even a legal XML character sequence
        return False
    return schema.validate(element)


# XSD 1.1 Part 2 (and identically XSD 1.0 Part 2): xs:boolean has whiteSpace=collapse,
# lexical space {true, false, 1, 0}. Only #x20, #x9, #xD and #xA are whitespace.
_VALID_BOOLEANS: Mapping[str, bool] = {
    'true': True,
    'false': False,
    '1': True,
    '0': False,
    ' \n0 ': False,
    ' true \r': True,
    '\ttrue\t': True,
    '\r\n1\r\n': True,
}
_INVALID_BOOLEANS: Sequence[str] = (
    '',
    ' ',
    'yes',
    'no',
    'TRUE',
    'True',
    'tru e',
    '01',
    '2',
    '\xa0true',
    'true\u2003',
    '\x0btrue',
)


class TestBooleanConverterLexicalSpace(unittest.TestCase):
    def test_valid_values(self):
        for xml_value, expected in _VALID_BOOLEANS.items():
            with self.subTest(xml_value=xml_value):
                self.assertIs(dataconverters.BooleanConverter.to_py(xml_value), expected)

    def test_invalid_values_raise(self):
        for xml_value in [*_INVALID_BOOLEANS, None]:
            with self.subTest(xml_value=xml_value), self.assertRaises(ValueError) as ctx:
                dataconverters.BooleanConverter.to_py(xml_value)
            self.assertIn(f'Invalid boolean value: {xml_value!r}', str(ctx.exception))

    def test_matches_lxml(self):
        # strict means: accept exactly what schema validation accepts
        for xml_value in [*_VALID_BOOLEANS, *_INVALID_BOOLEANS]:
            with self.subTest(xml_value=xml_value):
                try:
                    dataconverters.BooleanConverter.to_py(xml_value)
                    converter_accepts = True
                except ValueError:
                    converter_accepts = False
                self.assertEqual(converter_accepts, _lxml_accepts('boolean', xml_value))


def _lxml_list_has_length(xml_value: str, length: int) -> bool:
    """Return True if lxml splits xml_value (an xs:list of xs:string) into exactly length items."""
    schema = etree.XMLSchema(
        etree.fromstring(
            '<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">'
            '<xs:simpleType name="l"><xs:restriction><xs:simpleType><xs:list itemType="xs:string"/></xs:simpleType>'
            f'<xs:length value="{length}"/></xs:restriction></xs:simpleType>'
            '<xs:element name="e"><xs:complexType><xs:attribute name="a" type="l"/></xs:complexType></xs:element>'
            '</xs:schema>'
        )
    )
    element = etree.Element('e')
    element.set('a', xml_value)
    return schema.validate(element)


# xs:list has whiteSpace=collapse: items are separated by runs of #x20, #x9, #xD, #xA (XSD 1.1 Part 2, section 2.4.1.2).
_XML_LISTS: Mapping[str, Sequence[str]] = {
    'a b': ['a', 'b'],
    'a  b': ['a', 'b'],
    ' a b ': ['a', 'b'],
    'a\tb\nc\rd': ['a', 'b', 'c', 'd'],
    ' \n \t0xD3C00109\t \r0xD3C00108 \t ': ['0xD3C00109', '0xD3C00108'],
    '': [],
    ' \t\r\n ': [],
    'a\xa0b': ['a\xa0b'],  # U+00A0 is no XML whitespace
    'a\u2003b c': ['a\u2003b', 'c'],
}


class TestSplitXmlList(unittest.TestCase):
    def test_split(self):
        for xml_value, expected in _XML_LISTS.items():
            with self.subTest(xml_value=xml_value):
                self.assertEqual(dataconverters.split_xml_list(xml_value), expected)

    def test_vertical_tab_is_no_separator(self):
        # U+000B is whitespace for Python, but neither XML whitespace nor a legal XML character
        self.assertEqual(dataconverters.split_xml_list('a\x0bb'), ['a\x0bb'])

    def test_matches_lxml(self):
        for xml_value, expected in _XML_LISTS.items():
            with self.subTest(xml_value=xml_value):
                self.assertTrue(_lxml_list_has_length(xml_value, len(expected)))


class TestXmlListProperties(unittest.TestCase):
    def test_element_text_list_splits_on_xml_whitespace_only(self):
        hello_node = etree.Element(default_ns_helper.WSD.tag('Hello'))
        x_addrs = etree.SubElement(hello_node, default_ns_helper.WSD.tag('XAddrs'))
        x_addrs.text = '\n\thttps://a:1/x\r\nhttps://b:2/y\xa0z '
        hello = wsd_types.HelloType.from_node(hello_node)
        self.assertEqual(hello.XAddrs, ['https://a:1/x', 'https://b:2/y\xa0z'])

    def test_element_text_qname_list_splits_on_xml_whitespace_only(self):
        dpws_ns = default_ns_helper.DPWS.namespace
        host_node = etree.Element('Host', nsmap={'dpws': dpws_ns, 'x': 'urn:x'})
        types = etree.SubElement(host_node, default_ns_helper.DPWS.tag('Types'))
        types.text = '\tdpws:Device\r\n  x:Other\n'
        host = dpws_types.HostServiceType.from_node(host_node)
        self.assertEqual(
            [(q.namespace, q.localname) for q in host.Types],
            [(dpws_ns, 'Device'), ('urn:x', 'Other')],
        )


# xs:decimal (XSD 1.1 Part 2, section 3.3.3): whiteSpace=collapse, lexical space (\+|-)?([0-9]+(\.[0-9]*)?|\.[0-9]+).
# No exponent, no special values. Python's Decimal() accepts much more (exponents, NaN, underscores, non-ASCII digits).
_VALID_DECIMALS: Mapping[str, Decimal] = {
    '1': Decimal(1),
    '-1': Decimal(-1),
    '+1.5': Decimal('1.5'),
    '.5': Decimal('0.5'),
    '+.5': Decimal('0.5'),
    '1.': Decimal(1),
    '-0': Decimal(0),
    '007': Decimal(7),
    ' \t1.50\r\n': Decimal('1.50'),
    '0.000000000000001234567': Decimal('1.234567E-15'),
    '123456789012345678901234567890': Decimal(123456789012345678901234567890),
}
_INVALID_DECIMALS: Sequence[str] = (
    '',
    ' ',
    '.',
    '+',
    '+-1',
    '1.2.3',
    '1,5',
    '1 2',
    '0x10',
    '1E5',
    '1e-7',
    'NaN',
    'nan',
    'sNaN',
    'Infinity',
    'inf',
    '-INF',
    '1_000',
    '\u0661',  # ARABIC-INDIC DIGIT ONE
    '\xa01',
)


def _converter_accepts(xml_value: str) -> bool:
    try:
        dataconverters.DecimalConverter.to_py(xml_value)
    except ValueError:
        return False
    return True


class TestDecimalConverterLexicalSpace(unittest.TestCase):
    def test_valid_values(self):
        for xml_value, expected in _VALID_DECIMALS.items():
            with self.subTest(xml_value=xml_value):
                result = dataconverters.DecimalConverter.to_py(xml_value)
                self.assertIsInstance(result, Decimal)
                self.assertEqual(result, expected)

    def test_invalid_values_raise(self):
        for xml_value in _INVALID_DECIMALS:
            with self.subTest(xml_value=xml_value), self.assertRaises(ValueError) as ctx:
                dataconverters.DecimalConverter.to_py(xml_value)
            self.assertIn(f'Invalid decimal value: {xml_value!r}', str(ctx.exception))

    def test_matches_lxml(self):
        for xml_value in [*_VALID_DECIMALS, *_INVALID_DECIMALS]:
            with self.subTest(xml_value=xml_value):
                self.assertEqual(_converter_accepts(xml_value), _lxml_accepts('decimal', xml_value))


class TestDecimalConverterToXml(unittest.TestCase):
    def _assert_to_xml(self, cases: Mapping[Decimal | float, str]):
        for py_value, expected in cases.items():
            with self.subTest(py_value=py_value):
                xml_value = dataconverters.DecimalConverter.to_xml(py_value)
                self.assertEqual(xml_value, expected)
                self.assertTrue(_lxml_accepts('decimal', xml_value))

    def test_float_uses_shortest_round_trip_representation(self):
        # no magnitude dependent rounding
        self._assert_to_xml(
            {
                123.456789: '123.456789',
                1e-07: '0.0000001',
                1.5e-20: '0.000000000000000000015',
                0.1: '0.1',
                -0.5: '-0.5',
                42.0: '42',
                1e22: '10000000000000000000000',
            }
        )

    def test_decimal_with_exponent_is_written_in_plain_notation(self):
        self._assert_to_xml(
            {
                Decimal('1E-7'): '0.0000001',
                Decimal('1.234567E-15'): '0.000000000000001234567',
                Decimal('1E+2'): '100',
                Decimal('-1.50E+1'): '-15',
            }
        )

    def test_up_to_16_significant_digits_round_trip_exactly(self):
        values = (
            Decimal('1234567890.123456'),
            Decimal('0.1234567890123456'),
            Decimal(1234567890123456),
            Decimal('-9.999999999999999E-30'),
            Decimal('9.999999999999999E+30'),
        )
        for value in values:
            with self.subTest(value=value):
                xml_value = dataconverters.DecimalConverter.to_xml(value)
                self.assertEqual(dataconverters.DecimalConverter.to_py(xml_value), value)
        for value in (123.456789, 0.1, 1e-07, 1.5e-20, 2.718281828459045):
            with self.subTest(value=value):
                xml_value = dataconverters.DecimalConverter.to_xml(value)
                self.assertEqual(float(dataconverters.DecimalConverter.to_py(xml_value)), value)

    def test_more_than_16_significant_digits_are_rounded_half_even(self):
        self._assert_to_xml(
            {
                Decimal('1.2345678901234565'): '1.234567890123456',  # tie, 6 is even: round down
                Decimal('1.2345678901234575'): '1.234567890123458',  # tie, 7 is odd: round up
                Decimal(12345678901234567): '12345678901234570',
                0.1 + 0.2: '0.3',  # repr is 0.30000000000000004 (17 digits)
            }
        )

    def test_non_finite_values_raise(self):
        for value in (float('nan'), float('inf'), float('-inf'), Decimal('NaN'), Decimal('sNaN'), Decimal('-Infinity')):
            with self.subTest(value=value), self.assertRaises(ValueError) as ctx:
                dataconverters.DecimalConverter.to_xml(value)
            self.assertIn('Invalid decimal value', str(ctx.exception))


class TestXmlDecimalProperties(unittest.TestCase):
    def test_invalid_attribute_value_names_attribute(self):
        node = etree.Element('Value')
        node.set('Value', 'NaN')
        with self.assertRaises(ValueError) as ctx:
            pm_types.NumericMetricValue.from_node(node)
        self.assertIn("Invalid decimal value: 'NaN'", str(ctx.exception))
        self.assertIn("attribute 'Value'", str(ctx.exception))

    def test_list_attribute(self):
        node = etree.Element('Value')
        node.set('Samples', '1\t-2.5\n.5')
        self.assertEqual(
            pm_types.SampleArrayValue.from_node(node).Samples,
            [Decimal(1), Decimal('-2.5'), Decimal('0.5')],
        )

    def test_invalid_list_attribute_item_names_attribute(self):
        node = etree.Element('Value')
        node.set('Samples', '1 2 1E5')
        with self.assertRaises(ValueError) as ctx:
            pm_types.SampleArrayValue.from_node(node)
        self.assertIn("Invalid decimal value: '1E5'", str(ctx.exception))
        self.assertIn("attribute 'Samples'", str(ctx.exception))

    def test_invalid_element_text_names_element(self):
        node = etree.Element(msg_types.SetValue.NODETYPE)
        etree.SubElement(node, msg_qnames.OperationHandleRef).text = 'op'
        etree.SubElement(node, msg_qnames.RequestedNumericValue).text = 'Infinity'
        with self.assertRaises(ValueError) as ctx:
            msg_types.SetValue.from_node(node)
        self.assertIn("Invalid decimal value: 'Infinity'", str(ctx.exception))
        self.assertIn('RequestedNumericValue', str(ctx.exception))
