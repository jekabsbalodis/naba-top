"""Top 100 songs module to display all songs ranked by normalised points.

For unauthorized users displays Top 20 in random order
and rest of the songs (places 21+) in ranked order.

For authorized users displays all Top 100 songs in ranked order.
"""

import random
from typing import Final

import polars as pl
import streamlit as st

from app.data.get_data import get_all_songs_ranked, get_top100
from app.state.manage_state import StateKeys, load_state_value
from app.widgets.widgets import year_selector

FORECAST_ZONE: Final[int] = 20


def build_summary(df: pl.DataFrame) -> None:
    """Show summary statistics about the Top 100."""
    total_songs = len(df)
    top10_songs = len(df.filter(pl.col('chart_type') == 'top10'))
    top25_songs = total_songs - top10_songs

    col1, col2, col3 = st.columns(3)

    with col1:
        st.metric(label='Dziesmu skaits', value=total_songs)
    with col2:
        st.metric(label='Latviešu kompozīcijas', value=top10_songs)
    with col3:
        st.metric(label='Ārzemju dziesmas', value=top25_songs)


def build_ranked_list(df: pl.DataFrame, start: int = FORECAST_ZONE) -> None:
    """Display a dataframe with songs in ranked order.

    Selects only the place, artist and songname columns.
    By default starts at the first song after the forecast zone.
    """
    display_df = df.filter(pl.col('final_place') > start).select(
        [
            pl.col('final_place'),
            pl.col('artist'),
            pl.col('song_name'),
        ]
    )

    column_config = {
        'artist': st.column_config.TextColumn(
            label='Izpildītājs',
        ),
        'song_name': st.column_config.TextColumn(
            label='Dziesmas nosaukums',
        ),
        'final_place': st.column_config.NumberColumn(
            label='Vieta',
            width=50,
            pinned=True,
        ),
    }

    st.dataframe(
        display_df,
        height=35 * len(display_df) + 38,
        hide_index=True,
        placeholder='-',
        column_config=column_config,
        column_order=['final_place', 'artist', 'song_name'],
    )


def build_forecast_zone(df: pl.DataFrame) -> None:
    """Display shuffled info of songs in top positions in the chart.

    Displayed only for the user that are not logged in.
    """
    songs = df.select(['artist', 'song_name']).to_dicts()

    random.shuffle(songs)

    cols_per_row = 4
    for row in range(0, FORECAST_ZONE, cols_per_row):
        cols = st.columns(cols_per_row)
        for col, song in zip(cols, songs[row : row + cols_per_row], strict=True):
            with col:
                with st.container(border=True):
                    st.caption(song['artist'])
                    st.write(song['song_name'])


def top100_page() -> None:
    """Create page for Top 100 songs ranked."""
    load_state_value(key=StateKeys.SELECTED_YEAR)

    st.title('Radio NABA Top&nbsp;100 dziesmu tops')

    col1, col2 = st.columns([2, 3], vertical_alignment='top')

    with col1:
        year_selector()
        st.markdown(
            'Šeit apkopotas dziesmas no Top&nbsp;10 un Top&nbsp;25 '
            'topiem un sakārtotas pēc iegūto punktu skaita'
        )

    with col2:
        build_summary(
            get_all_songs_ranked(year=st.session_state[StateKeys.SELECTED_YEAR])
        )

    top100 = get_top100(year=st.session_state[StateKeys.SELECTED_YEAR])

    if st.user.is_logged_in:
        build_ranked_list(top100, start=0)
        st.divider()
        st.button('Iziet', on_click=st.logout, type='tertiary')

    if not st.user.is_logged_in:
        st.subheader('Naba Top&nbsp;100 saraksta pirmās 20 dziesmas.')
        st.caption('Dziesmas attēlotas sajauktā secībā.')

        build_forecast_zone(top100.head(20))

        st.subheader('Pārējās Topa dziesmas.')
        st.caption('Dziesmas attēlotas tādā secībā, kā tās ierindojas kopējā topā.')

        build_ranked_list(top100)

        st.divider()
        st.button('Pievienoties', on_click=st.login, type='tertiary')
