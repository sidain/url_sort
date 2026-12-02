<?php

use App\Models\Link;
use Livewire\Component;

new class extends Component
{   
    public function render()
    {
        


        return $this->view([
            'links' => Link::query()->orderBy('id')->limit(100)->get(),
        ]);
    }

};
?>

<div>
    {{-- Walk as if you are kissing the Earth with your feet. - Thich Nhat Hanh --}}

    <div>
        <p> Links ({{ $links->count() }}) shown, max 100</p>
    </div>

    <div>
    </div>

    <div>
        <!-- <table> -->
        <div>
            @forelse ($links as $link)
                <div>
                    <!-- <tr> -->
                        <!-- <td> -->
                            <strong>
                                <span>
                                    {{ $link->title ?? 'Untitled' }}
                                </span>

                                <span>
                                    [ {{ $link->category ?? 'unknown' }}
                                </span>

                                <span>
                                    | {{ $link->status ?? 'pending' }} ]
                                </strong><br />

                                <span>
                                    {{ $link->url }}
                                </span>
                            </strong>
                        <!-- </td> -->
                    <!-- </tr> -->
                </div><br />
            @empty
                    <!-- <tr><td><strong>No links found</strong></td></tr> -->
            @endforelse
        </div>
        <!-- </table> -->
    </div>
</div>