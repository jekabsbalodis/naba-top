"""Custom widgets for the Streamlit application.

Provides reusable widgets with state management.
"""

from datetime import timedelta

import streamlit as st

from app.data.get_data import get_available_years, get_date_range
from app.state.manage_state import StateKeys, store_state_value


def shared_slider(
    key: str = StateKeys.SELECTED_WEEK,
    year: int | None = None,
):
    """Create a reusable date slider with state persistance.

    Args:
        key: The state key to use for storing the selected value.
        Defaults to SELECTED_WEEK from StateKeys enum.
        year: The year user has selected with the `year_selector` widget.

    Returns:
        Preconfigured Streamlit slider widget.

    """
    if year is None:
        year = st.session_state[StateKeys.SELECTED_YEAR]

    min_date, max_date = get_date_range(year)
    return st.slider(
        'Datuma izvēle',
        min_value=min_date,
        max_value=max_date,
        step=timedelta(weeks=1),
        key='_' + key,
        on_change=store_state_value,
        kwargs={'key': key},
        label_visibility='visible',
        format='localized',
    )


def year_selector(key: str = StateKeys.SELECTED_YEAR):
    """Create a reusable year selector with state persistance.

    Args:
        key: The state key to use for storing the selected value.
        Defaults to SELECTED_YEAR from StateKeys enum.

    Returns:
        Preconfigured Streamlit year selector.

    """
    years = get_available_years()

    return st.segmented_control(
        'Gads',
        options=years,
        selection_mode='single',
        required=True,
        key='_' + key,
        on_change=store_state_value,
        kwargs={'key': key},
        label_visibility='visible',
    )
