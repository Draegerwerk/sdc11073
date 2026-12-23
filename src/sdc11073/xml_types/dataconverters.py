"""Converters that translate between XML string representations and Python values."""

from __future__ import annotations

import decimal
import re
from typing import TYPE_CHECKING, Any, ClassVar, Final, Protocol

from sdc11073.xml_types import isoduration

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

STRICT_VALUE_CHECK = True

# Whitespace as defined by XML and used by the XSD whiteSpace facet (XSD 1.1 Part 2, section 4.3.6).
# Python's str.strip()/str.split() also treat other characters (e.g. U+00A0, U+000B) as whitespace, XSD does not.
__XML_WHITESPACE__: Final[str] = ' \t\r\n'
__XML_WHITESPACE_RUN__: Final[re.Pattern[str]] = re.compile(f'[{__XML_WHITESPACE__}]+')


def split_xml_list(xml_value: str) -> Sequence[str]:
    """Split the lexical representation of an xs:list into its items.

    Items are separated by runs of XML whitespace (XSD 1.1 Part 2, section 2.4.1.2: whiteSpace is collapse).

    :param xml_value: the XML string value.
    :return: the list items, empty if the value contains only whitespace.
    """
    return [item for item in __XML_WHITESPACE_RUN__.split(xml_value) if item]


class DataConverterProtocol(Protocol):
    """Protocol for converters between XML string values and Python values."""

    def to_py(self, xml_value: str) -> Any:
        """Convert a single XML string value to its Python representation.

        :param xml_value: the XML string value.
        :return: the Python representation.
        """

    def to_xml(self, py_value: Any) -> str:
        """Convert a Python value to its XML string representation.

        :param py_value: the Python value.
        :return: the XML string representation.
        """

    def check_valid(self, py_value: Any) -> None:
        """Verify that the Python value is valid for this converter.

        :param py_value: the Python value to check.
        """

    def elem_to_py(self, xml_value: str) -> Any:
        """Convert a single list element from XML to its Python representation.

        :param xml_value: the XML string value of the element.
        :return: the Python representation of the element.
        """


class NullConverter:
    """Pass-through converter that performs no conversion and no validation."""

    @staticmethod
    def to_py(xml_value: str) -> str:
        """Return the XML value unchanged.

        :param xml_value: the XML string value.
        :return: the unchanged value.
        """
        return xml_value

    @staticmethod
    def to_xml(py_value: str) -> str:
        """Return the Python value unchanged.

        :param py_value: the Python value.
        :return: the unchanged value.
        """
        return py_value

    @staticmethod
    def check_valid(py_value: Any) -> None:
        """Accept any value without validation.

        :param py_value: the Python value to check.
        """

    @staticmethod
    def elem_to_py(xml_value: str) -> str:
        """Return the list element unchanged.

        :param xml_value: the XML string value of the element.
        :return: the unchanged value.
        """
        return xml_value


class ClassCheckConverter(NullConverter):
    """No conversion, only type checking."""

    def __init__(self, *klass: type) -> None:
        """Store the classes that values are checked against.

        :param klass: the classes that valid values may be instances of.
        """
        self._klass = klass

    def check_valid(self, py_value: Any) -> None:
        """Verify that the value is an instance of one of the configured classes.

        :param py_value: the Python value to check.
        """
        if STRICT_VALUE_CHECK and py_value is not None and not isinstance(py_value, self._klass):
            msg = f'Value can only be {[cls.__name__ for cls in self._klass]}, got {type(py_value)}'
            raise ValueError(msg)


class EnumConverter(NullConverter):
    """Convert between enums and strings."""

    def __init__(self, klass: type) -> None:
        """Store the enum class used for conversion.

        :param klass: the enum class.
        """
        self._klass = klass

    def to_py(self, xml_value: str) -> Any:
        """Convert an XML string value to an enum member.

        :param xml_value: the XML string value.
        :return: the corresponding enum member.
        """
        return self._klass(xml_value)

    def to_xml(self, py_value: Any) -> str:
        """Convert an enum member to its XML string value.

        :param py_value: the enum member (or plain value).
        :return: the XML string value.
        """
        return py_value.value if hasattr(py_value, 'value') else py_value

    def check_valid(self, py_value: Any) -> None:
        """Verify that the value is an instance of the configured enum class.

        :param py_value: the Python value to check.
        """
        if STRICT_VALUE_CHECK and py_value is not None:
            if not isinstance(py_value, self._klass):
                msg = f'Value can only be {self._klass.__name__}, got {type(py_value)}'
                raise ValueError(msg)


class StringConverter(NullConverter):
    """Convert an XML string to a python string and None to an empty string."""

    @staticmethod
    def to_py(xml_value: str | None) -> str:
        """Convert an XML string value to a Python string, mapping None to an empty string.

        :param xml_value: the XML string value or None.
        :return: the string value.
        """
        return xml_value or ''

    @staticmethod
    def check_valid(py_value: Any) -> None:
        """Verify that the value is a string.

        :param py_value: the Python value to check.
        """
        if STRICT_VALUE_CHECK and py_value is not None:
            if not isinstance(py_value, str):
                msg = f'Value can only be str, got {type(py_value)}'
                raise ValueError(msg)


class ListConverter(NullConverter):
    """Convert list elements from and to XML."""

    def __init__(self, element_converter: DataConverterProtocol) -> None:
        """Store the converter used for each list element.

        :param element_converter: the converter applied to individual elements.
        """
        if not hasattr(element_converter, 'check_valid'):
            raise TypeError
        self._element_converter = element_converter

    def check_valid(self, py_value: Any) -> None:
        """Verify that the value is a list and that each element is valid.

        :param py_value: the Python value to check.
        """
        if STRICT_VALUE_CHECK and py_value is not None:
            if not isinstance(py_value, list):
                msg = f'Value must be an instance of {type(list)}, got {type(py_value)}'
                raise ValueError(msg)
            for elem in py_value:
                self._element_converter.check_valid(elem)

    def to_py(self) -> Any:
        """Raise NotImplementedError; use :meth:`elem_to_py` for list elements."""
        raise NotImplementedError

    def to_xml(self) -> Any:
        """Raise NotImplementedError; use :meth:`elem_to_xml` for list elements."""
        raise NotImplementedError

    def elem_to_py(self, xml_value: str) -> Any:
        """Convert a single list element from XML to its Python representation.

        :param xml_value: the XML string value of the element.
        :return: the Python representation of the element.
        """
        return self._element_converter.to_py(xml_value)

    def elem_to_xml(self, py_value: Any) -> str:
        """Convert a single list element from Python to its XML representation.

        :param py_value: the Python value of the element.
        :return: the XML string representation of the element.
        """
        return self._element_converter.to_xml(py_value)


class TimestampConverter(NullConverter):
    """BICEPS Timestamp.

    XML representation: integer, representing timestamp in milliseconds
    Python representation: float in seconds
    """

    @classmethod
    def to_py(cls, xml_value: str) -> float | None:
        """Convert an XML timestamp in milliseconds to seconds.

        :param xml_value: the XML string value in milliseconds, or None.
        :return: the timestamp in seconds, or None.
        """
        if xml_value is None:
            return None
        return int(xml_value) / 1000

    @staticmethod
    def to_xml(py_value: float | decimal.Decimal) -> str:
        """Convert a timestamp in seconds to an XML string in milliseconds.

        :param py_value: the timestamp in seconds.
        :return: the XML string value in milliseconds.
        """
        return str(int(py_value * 1000))

    @staticmethod
    def check_valid(py_value: Any) -> None:
        """Verify that the value is a non-negative number.

        :param py_value: the Python value to check.
        """
        if STRICT_VALUE_CHECK and py_value is not None:
            if not isinstance(py_value, (float, int, decimal.Decimal)):
                msg = f'Timestamp can only be float, integer or Decimal, got {type(py_value)}'
                raise ValueError(msg)
            if py_value < 0:
                msg = f'Timestamp can only have positive values, got {py_value}'
                raise ValueError(msg)


class DecimalConverter(NullConverter):
    """Convert between xs:decimal strings and Python Decimal values (XSD 1.1 Part 2, section 3.3.3)."""

    # Lexical space of xs:decimal, after whitespace collapse: no exponent, no special values.
    # Explicit [0-9], because \d also matches non-ASCII digits.
    _LEXICAL_REPRESENTATION: Final[re.Pattern[str]] = re.compile(r'[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)')

    # XSD 1.1 minimal conformance: decimal values with 16 significant digits must be supported.
    # Values with up to 16 significant digits are written losslessly, regardless of their magnitude.
    # Every parameter is set explicitly, so the result does not depend on the (mutable) decimal.DefaultContext.
    _CONTEXT: Final[decimal.Context] = decimal.Context(
        prec=16,
        rounding=decimal.ROUND_HALF_EVEN,
        Emin=decimal.MIN_EMIN,
        Emax=decimal.MAX_EMAX,
        capitals=1,
        clamp=0,
        flags=[],
        traps=[decimal.InvalidOperation, decimal.Overflow],
    )

    @classmethod
    def to_py(cls, xml_value: str | None) -> decimal.Decimal | None:
        """Convert an xs:decimal string to a Python Decimal.

        :param xml_value: the XML string value, or None.
        :return: the Decimal value, or None.
        :raises ValueError: if the value is not a valid xs:decimal.
        """
        if xml_value is None:
            return None
        collapsed = xml_value.strip(__XML_WHITESPACE__)
        if cls._LEXICAL_REPRESENTATION.fullmatch(collapsed) is None:
            msg = f'Invalid decimal value: {xml_value!r}'
            raise ValueError(msg)
        return decimal.Decimal(collapsed)

    @classmethod
    def to_xml(cls, py_value: decimal.Decimal | float) -> str:
        """Convert a Python number to an xs:decimal string.

        Floats are converted via their shortest round-trip representation (repr), not their exact binary value.
        The result is rounded to 16 significant digits (half even) and written in plain notation
        without exponent and without trailing zeros.

        :param py_value: the Decimal, float or int value.
        :return: the XML string representation.
        :raises ValueError: if the value is not finite (NaN or infinity).
        """
        value = decimal.Decimal(repr(py_value)) if isinstance(py_value, float) else decimal.Decimal(py_value)
        if not value.is_finite():
            msg = f'Invalid decimal value: {py_value!r} (xs:decimal must be finite)'
            raise ValueError(msg)
        # TODO(#511): clarify with the team whether a Decimal with more than 16 significant digits  # noqa: FIX002
        #  should raise a ValueError instead of being rounded (floats would still be rounded, they are approximate).
        rounded = value.normalize(cls._CONTEXT)  # rounds to 16 significant digits and strips trailing zeros
        return format(rounded, 'f')

    @staticmethod
    def check_valid(py_value: Any) -> None:
        """Verify that the value is a Decimal.

        :param py_value: the Python value to check.
        """
        if STRICT_VALUE_CHECK and py_value is not None:
            if not isinstance(py_value, decimal.Decimal):
                msg = f'expected a decimal, got {type(py_value)}'
                raise ValueError(msg)


class IntegerConverter(NullConverter):
    """Convert between XML integer strings and Python int values."""

    @staticmethod
    def to_py(xml_value: str) -> int | None:
        """Convert an XML integer string to a Python int.

        :param xml_value: the XML string value, or None.
        :return: the int value, or None.
        """
        if xml_value is None:
            return None
        return int(xml_value)

    @staticmethod
    def to_xml(py_value: int) -> str:
        """Convert a Python int to an XML integer string.

        :param py_value: the int value.
        :return: the XML string representation.
        """
        return str(py_value)

    @staticmethod
    def check_valid(py_value: Any) -> None:
        """Verify that the value is an integer.

        :param py_value: the Python value to check.
        """
        if STRICT_VALUE_CHECK and py_value is not None:
            if not isinstance(py_value, int):
                msg = f'expected an integer, got {type(py_value)}'
                raise ValueError(msg)


class UnsignedIntConverter(IntegerConverter):
    """Convert between XML strings and Python 32-bit unsigned int values."""

    MAX = 1 << 32

    @classmethod
    def check_valid(cls, py_value: Any) -> None:
        """Verify that the value is a non-negative integer within the 32-bit range.

        :param py_value: the Python value to check.
        """
        if STRICT_VALUE_CHECK and py_value is not None:
            if not (isinstance(py_value, int) and 0 <= py_value <= cls.MAX):
                msg = f'expected an unsigned integer, got {type(py_value)} value={py_value}'
                raise ValueError(msg)


class UnsignedLongConverter(IntegerConverter):
    """Convert between XML strings and Python 64-bit unsigned int values."""

    MAX = 1 << 64


class BooleanConverter(NullConverter):
    """Convert between XML boolean strings and Python bool values."""

    _LEXICAL_MAPPING: ClassVar[Mapping[str, bool]] = {'true': True, '1': True, 'false': False, '0': False}

    @classmethod
    def to_py(cls, xml_value: str) -> bool:
        """Convert an XML boolean string to a Python bool.

        Accepts the lexical space of xs:boolean (XSD 1.1 Part 2, section 3.3.2) after collapsing whitespace.

        :param xml_value: the XML string value.
        :return: True for ``'true'`` or ``'1'``, False for ``'false'`` or ``'0'``.
        :raises ValueError: if the value is not a valid xs:boolean.
        """
        try:
            return cls._LEXICAL_MAPPING[xml_value.strip(__XML_WHITESPACE__)]
        except (KeyError, AttributeError):
            msg = f'Invalid boolean value: {xml_value!r}'
            raise ValueError(msg) from None

    @staticmethod
    def to_xml(py_value: bool) -> str:
        """Convert a Python bool to an XML boolean string.

        :param py_value: the bool value.
        :return: ``'true'`` or ``'false'``.
        """
        if py_value:
            return 'true'
        return 'false'

    @staticmethod
    def check_valid(py_value: Any) -> None:
        """Verify that the value is a boolean.

        :param py_value: the Python value to check.
        """
        if STRICT_VALUE_CHECK and py_value is not None:
            if not isinstance(py_value, bool):
                msg = f'expected a boolean, got {type(py_value)}'
                raise ValueError(msg)


class DurationConverter(NullConverter):
    """Convert between XML ISO 8601 duration strings and Python duration values."""

    @staticmethod
    def to_py(xml_value: str) -> isoduration.ParsedDurationType | None:
        """Convert an XML ISO 8601 duration string to a Python duration.

        :param xml_value: the XML string value, or None.
        :return: the parsed duration, or None.
        """
        if xml_value is None:
            return None
        return isoduration.parse_duration(xml_value)

    @staticmethod
    def to_xml(py_value: isoduration.DurationType) -> str:
        """Convert a Python duration to an XML ISO 8601 duration string.

        :param py_value: the duration value.
        :return: the XML string representation.
        """
        return isoduration.duration_string(py_value)

    @staticmethod
    def check_valid(py_value: Any) -> None:
        """Verify that the value is a number.

        :param py_value: the Python value to check.
        """
        if STRICT_VALUE_CHECK and py_value is not None:
            if not isinstance(py_value, (int, float, decimal.Decimal)):
                msg = f'expected a number, got {type(py_value)}'
                raise ValueError(msg)
