"""Unit tests for dataconverters module."""

import unittest
from collections.abc import Mapping, Sequence
from decimal import Decimal

from lxml import etree

from sdc11073.namespaces import default_ns_helper
from sdc11073.xml_types import dataconverters, dpws_types, wsd_types


class TestDataConverters(unittest.TestCase):
    def test_decimal_converter(self):
        before = dataconverters.DecimalConverter.USE_DECIMAL_TYPE
        try:
            dataconverters.DecimalConverter.USE_DECIMAL_TYPE = False
            self.assertEqual(dataconverters.DecimalConverter.to_py('123'), 123)
            self.assertEqual(dataconverters.DecimalConverter.to_py('123.45'), 123.45)

            dataconverters.DecimalConverter.USE_DECIMAL_TYPE = True
            self.assertEqual(dataconverters.DecimalConverter.to_py('123'), Decimal(123))
            self.assertEqual(dataconverters.DecimalConverter.to_py('123.450'), Decimal('123.45'))

            # to_xml method should handle floats, ints and Decimals always identically
            for use_decimal_type in (True, False):
                dataconverters.DecimalConverter.USE_DECIMAL_TYPE = use_decimal_type
                self.assertEqual(dataconverters.DecimalConverter.to_xml(42), '42')
                self.assertEqual(dataconverters.DecimalConverter.to_xml(42.1), '42.1')
                self.assertEqual(dataconverters.DecimalConverter.to_xml(Decimal('42.1')), '42.1')
                self.assertEqual(dataconverters.DecimalConverter.to_xml(Decimal('42.0')), '42')
                self.assertEqual(dataconverters.DecimalConverter.to_xml(Decimal('42.100')), '42.1')
                self.assertEqual(dataconverters.DecimalConverter.to_xml(Decimal('0E-15')), '0')
                self.assertEqual(dataconverters.DecimalConverter.to_xml(Decimal('1.23E-1')), '0.123')
        finally:
            dataconverters.DecimalConverter.USE_DECIMAL_TYPE = before  # reset flag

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
